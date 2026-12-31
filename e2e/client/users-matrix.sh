#!/usr/bin/env bash
# The permission matrix: the same operations by several users, on any
# filesystem. `run-client.sh users` runs it on ext4 and on churnfs and compares
# the lines it prints. It must not know which of the two it is on.
#
#   users-matrix.sh setup <dir>     as root, make the files and directories
#   users-matrix.sh act <dir>       the operations: "<case> | <user> | <op> | <result>"
#   users-matrix.sh observe <dir>   what is left: "observe | <path> | <attributes>"
#
# Env: USERS_START, seconds since the epoch at the start of the run.
set -uo pipefail
export LC_ALL=C
umask 022

SELF=$(readlink -f "$0")
FILE_MODES="0600 0640 0644 0444 0000 0111 0077 0604"
DIR_MODES="0700 0750 0755 0711 0744 0733 0300 0666 0000 1777 1770 2775"
USERS="owner group member other root"
BROKEN=0

as() {  # as <user> cmd...
  local ids
  case $1 in
    owner)  ids="--reuid 1001 --regid 1001 --clear-groups" ;;
    group)  ids="--reuid 1002 --regid 2000 --clear-groups" ;;
    member) ids="--reuid 1003 --regid 1003 --groups 2000" ;;
    other)  ids="--reuid 1004 --regid 1004 --clear-groups" ;;
    many)   ids="--reuid 1005 --regid 1005 --groups $(seq -s, 3001 3016),4000" ;;
    root)   ids="--reuid 0 --regid 0 --clear-groups" ;;
  esac
  shift
  # shellcheck disable=SC2086
  setpriv $ids "$@"
}

# run <dir> <case> <user> <function> [args...]: one shell as that user, in
# that directory. It must get to its end, or the results mean nothing.
run() {
  local dir=$1; shift
  (cd "$dir" && as "$2" bash "$SELF" case "$@") \
    || { echo "case '$1' as $2 did not finish" >&2; BROKEN=1; false; }
}

# t <operation> <cmd...>: run it and print "ok" with its output, or the error.
t() {
  local op=$1 out rc; shift
  out=$("$@" 2>&1); rc=$?
  out=${out//$'\n'/ }
  if [[ $rc -eq 0 ]]; then out="ok${out:+ $out}"
  elif [[ "$out" == *": "* ]]; then out=${out##*: }
  else out="exit $rc"; fi
  echo "$CASE | $WHO | $op | $out"
}

# --- operations ------------------------------------------------------------
rights() {  # what access(2) says
  local r=-; [[ -r $1 ]] && r=r
  [[ -w $1 ]] && r+=w || r+=-
  [[ -x $1 ]] && r+=x || r+=-
  echo "$r"
}
readall() { cat "$1" > /dev/null; }
open_append() { : >> "$1"; }
append() { printf x | dd of="$1" oflag=append conv=notrunc,fsync status=none; }
append_fd3() { printf x | dd conv=notrunc,fsync status=none >&3; }
create() { : > "$1"; }
create_excl() { set -C; : > "$1"; }
write_new() { umask "$1"; echo data > "$2"; }
write_excl() { umask "$1"; set -C; echo data > "$2"; }

# --- cases, run as a user --------------------------------------------------
file_ops() {
  t rights rights f
  t read readall f
  t run ./f
  t "open for append" open_append f
  t append append f
  t truncate truncate -s 4 f
  t "touch now" touch -c f
  t "touch then" touch -c -d @1000000 f
}

dir_ops() {
  t rights rights d
  t list ls -1 d
  t "read file" cat d/f
  t cd cd d
  t create create d/new
  t mkdir mkdir d/nd
  t symlink ln -s x d/sl
  t rename mv -fT d/f d/g
  t unlink unlink d/victim
  t rmdir rmdir d/sub
}

new_ops() {
  t create create d/file
  t mkdir mkdir d/dir
  t symlink ln -s target d/sl
  t "create exclusive" create_excl d/excl
  t link link d/file d/hard
  local m
  for m in 0333 0777; do
    t "write new, umask $m" write_new $m "d/new-$m"
    t "write new exclusive, umask $m" write_excl $m "d/excl-$m"
  done
  t "create for setgid" create d/setgid
  t "chmod 2755" chmod 2755 d/setgid
}

chmod_ops() { t "chmod 0600" chmod 0600 f; }
chmod_owner() {
  t "chmod u+s" chmod u+s suid
  t "chmod g+s, not in the group" chmod g+s sgid
}

chown_owner() {
  t "chown to itself" chown 1001 same
  t "chown to another" chown 1002 away
  t "chgrp to its group" chgrp 1001 own-group
  t "chgrp to a foreign group" chgrp 5000 foreign-group
  t "chgrp -h of its link" chgrp -h 1001 link-owner
}
chown_ops() {
  t "chown to the caller" chown "$(id -u)" "f-$WHO"
  t "chgrp to the same group" chgrp 2000 "g-$WHO"
  t "chown -h of a link" chown -h "$(id -u)" "link-$WHO"
}
chown_member() {  # of its own files
  t "chgrp to a supplementary group" chgrp 2000 member-group
  t "chgrp to a foreign group" chgrp 5000 member-foreign
}
chown_root() {
  t "chown and chgrp" chown 1002:5000 given
  t "chown of a setuid file" chown 1002 setid
}

times_ops() {
  t "touch now" touch -c now
  t "touch then" touch -c -d @1000000 then
}

rename_ops() {  # as owner
  t "over another's file" mv -fT open/mine open/theirs
  t "over another's file, sticky" mv -fT sticky/mine sticky/theirs
  t "another's file out of sticky" mv -fT sticky/theirs2 open/out
  t "own file out of sticky" mv -fT sticky/mine2 open/out2
  t "into a directory without w" mv -fT open/mine3 closed/in
  t "another's directory, same parent" mv -fT open/dir1 open/dir1-moved
  t "another's directory, new parent" mv -fT open/dir2 open2/dir2
  t "own directory, new parent" mv -fT open/dir3 open2/dir3
}

link_ops() {  # as owner
  t "own file" link mine open/l-mine
  t "another's 0644 file" link theirs-0644 open/l-0644
  t "another's 0666 file" link theirs-0666 open/l-0666
  t "into a directory without w" link mine closed/l-mine
}

# The creator goes on through the file it has open.
open_owner() {
  {
    t "chmod 0444" chmod 0444 ro
    t "write to the open file" append_fd3
    t "open again" open_append ro
  } 3>>ro
  # No read before the chmod: the client would answer the next one itself.
  {
    t "chmod 0000" chmod 0000 zero
    t "read from the open file" cat <&3
  } 3<zero
}
# Another user has the file open while the owner shuts it out. Descriptors 4
# and 5 lead to act() and back.
hold_read() {
  { echo ready >&4; read -r -t 60 -u 5 || exit 1
    t "read from the open file" cat <&3; } 3<held-read
}
hold_write() {
  { echo ready >&4; read -r -t 60 -u 5 || exit 1
    t "write to the open file" append_fd3; } 3>>held-write
}
shut_out() { t "chmod 0600" chmod 0600 "$1"; }

setid_ops() {
  t append append "w-$WHO"
  t truncate truncate -s 1 "t-$WHO"
}

root_ops() {
  t "create in a 0700 directory" create private/new
  t "unlink in a sticky directory" unlink sticky/theirs
  t "run 0644" ./prog-0644
  t "run 0111" ./prog-0111
}

tar_copy() { tar -cf - t | tar -xpf - "$@" -C out; }
make_tree() {
  mkdir -p t/ro && echo one > t/one && ln t/one t/two && ln -s one t/sl \
    && echo ro > t/ro/f && chmod 0444 t/ro/f && chmod 0640 t/one \
    && touch -d @1500000000 t/one t/ro/f && chmod 0555 t/ro
}
tar_user() {
  t "make a tree" make_tree
  t "copy it with tar" tar_copy
  t "rm -rf" rm -rf t
}
tar_root() { t "copy it with tar" tar_copy --numeric-owner; }

group_ops() {
  t "read, 1st group" readall g-3001
  t "read, 17th group" readall g-4000
}

# --- phases ----------------------------------------------------------------
# put <path> <uid:gid> <mode> [content]
put() { echo "${4:-data}" > "$1" && chown "$2" "$1" && chmod "$3" "$1"; }
prog() { cp /bin/true "$1" && chown "$2" "$1" && chmod "$3" "$1"; }
dir() { mkdir -p "$1" && chown "$2" "$1" && chmod "$3" "$1"; }

setup() {
  set -e
  mkdir "$1"; cd "$1"
  local m u k
  for m in $FILE_MODES; do for u in $USERS; do
    mkdir -p "file/$m-$u"
    prog "file/$m-$u/f" 1001:2000 "$m"
  done; done
  for m in $DIR_MODES; do for u in $USERS; do
    mkdir -p "dir/$m-$u/d/sub"
    put "dir/$m-$u/d/f" 1004:1004 0644
    put "dir/$m-$u/d/victim" 1004:1004 0644
    dir "dir/$m-$u/d" 1001:2000 "$m"
  done; done
  for u in owner member other root; do
    dir "new/plain-$u/d" 0:0 0777
    dir "new/setgid-$u/d" 0:2000 2777
  done

  for u in $USERS; do mkdir -p "chmod/$u"; put "chmod/$u/f" 1001:2000 0664; done
  put chmod/suid 1001:2000 0755; put chmod/sgid 1001:2000 0755

  mkdir chown
  for k in same away own-group foreign-group given; do put "chown/$k" 1001:2000 0644; done
  put chown/setid 1001:2000 6755
  for k in group foreign; do put "chown/member-$k" 1003:1003 0644; done
  for u in owner member other; do
    put "chown/f-$u" 1001:2000 0664; put "chown/g-$u" 1001:2000 0664
    ln -s x "chown/link-$u"; chown -h 1001:2000 "chown/link-$u"
  done

  for u in owner member other root; do
    mkdir -p "times/$u"
    put "times/$u/now" 1001:2000 0664; put "times/$u/then" 1001:2000 0664
    touch -d @2000000 "times/$u/now" "times/$u/then"
  done

  dir rename/open 0:0 0777; dir rename/open2 0:0 0777
  dir rename/sticky 0:0 1777; dir rename/closed 0:0 0755
  put rename/open/mine 1001:1001 0644 mine; put rename/open/mine3 1001:1001 0644 mine
  put rename/sticky/mine 1001:1001 0644 mine; put rename/sticky/mine2 1001:1001 0644 mine
  put rename/open/theirs 1004:1004 0600; put rename/sticky/theirs 1004:1004 0666
  put rename/sticky/theirs2 1004:1004 0666
  dir rename/open/dir1 1004:1004 0755; dir rename/open/dir2 1004:1004 0755
  dir rename/open/dir3 1001:1001 0755

  dir link/open 0:0 0777; dir link/closed 0:0 0755
  put link/mine 1001:1001 0644; put link/theirs-0644 1004:1004 0644
  put link/theirs-0666 1004:1004 0666

  mkdir open
  put open/ro 1001:1001 0644; put open/zero 1001:1001 0644
  put open/held-read 1001:1001 0666; put open/held-write 1001:1001 0666

  mkdir setid
  for u in owner member root; do
    put "setid/w-$u" 1001:2000 6775; put "setid/t-$u" 1001:2000 6775
  done

  dir root/private 1001:1001 0700; dir root/sticky 1001:1001 1777
  put root/sticky/theirs 1004:1004 0600
  prog root/prog-0644 1001:1001 0644; prog root/prog-0111 1001:1001 0111

  dir tar/owner 1001:1001 0755; dir tar/owner/out 1001:1001 0755
  mkdir -p tar/root/out; (cd tar/root; make_tree; chown -Rh 1001:2000 t)

  mkdir groups
  put groups/g-3001 0:3001 0640; put groups/g-4000 0:4000 0640
}

act() {
  cd "$1" || exit 1
  local m u d
  for m in $FILE_MODES; do for u in $USERS; do
    run "file/$m-$u" "file $m" "$u" file_ops
  done; done
  for m in $DIR_MODES; do for u in $USERS; do
    run "dir/$m-$u" "directory $m" "$u" dir_ops
  done; done
  for d in plain setgid; do for u in owner member other root; do
    run "new/$d-$u" "new in $d" "$u" new_ops
  done; done
  for u in $USERS; do run "chmod/$u" chmod "$u" chmod_ops; done
  run chmod chmod owner chmod_owner
  run chown chown owner chown_owner
  for u in owner member other; do run chown chown "$u" chown_ops; done
  run chown chown member chown_member
  run chown chown root chown_root
  for u in owner member other root; do run "times/$u" times "$u" times_ops; done
  run rename rename owner rename_ops
  run link link owner link_ops

  run open open owner open_owner
  local io; io=$(mktemp -d)
  mkfifo "$io/up" "$io/down"
  exec 4<>"$io/up" 5<>"$io/down"
  for d in read write; do
    run open open other "hold_$d" &
    read -r -t 60 -u 4 || { echo "no holder for $d" >&2; exit 1; }
    run open "open for $d" owner shut_out "held-$d"
    echo go >&5
    wait $! || BROKEN=1
  done
  exec 4>&- 5>&-; rm -r "$io"

  for u in owner member root; do run setid setid "$u" setid_ops; done
  run root root root root_ops
  run tar/owner tar owner tar_user
  run tar/root tar root tar_root
  run groups groups many group_ops
  return $BROKEN
}

# Sizes, times and link counts of directories depend on the filesystem.
observe() {
  cd "$1" || exit 1
  declare -A sums
  local sum path type mode uid gid nlink size mtime target start=${USERS_START:?}
  while read -r sum path; do sums[${path#./}]=${sum:0:12}; done \
    < <(find . -type f -exec sha256sum {} +)
  while IFS='|' read -r path type mode uid gid nlink size mtime target; do
    case $type in
      d) echo "observe | $path | dir $mode $uid:$gid" ;;
      l) echo "observe | $path | link $mode $uid:$gid -> $target" ;;
      *) mtime=${mtime%.*}
         (( mtime >= start - 2 && mtime < start + 3600 )) && mtime=now
         echo "observe | $path | $type $mode $uid:$gid nlink=$nlink size=$size mtime=$mtime ${sums[$path]:-unreadable}" ;;
    esac
  done < <(find . -mindepth 1 -printf '%P|%y|%m|%U|%G|%n|%s|%T@|%l\n' | sort)
}

case "${1:-}" in
  setup|act|observe) "$1" "${2:?directory}" ;;
  case) CASE=$2 WHO=$3; shift 3; "$@"; exit 0 ;;
  *) echo "usage: $0 setup|act|observe <dir>" >&2; exit 2 ;;
esac
