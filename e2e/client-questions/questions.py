#!/usr/bin/env python3
"""The questions to the Linux NFSv4.0 client, and the answers on which the
design rests. Each answer is a check; the ids are those of "Answers of 4.11a"
in docs/plan-items.md.

Runs in the container of ../client-questions.sh, which has the options.
Exit status: 0 all as expected, 1 the client or a program does something else,
also if another question could not be asked, 2 it could not be asked.
"""
import argparse
import os
import re
import signal
import sys
import time
import traceback

import fake
import tls
from fake import (ACCESS, BAD_STATEID, DELAY, EXPIRED, FS_LOCATIONS, MOVED, NO_GRACE, RECLAIM_BAD,
                  RECLAIM_CONFLICT, STALE, STALE_STATEID, NAME_OF_ERROR, OPS, Node, has, mask)
from harness import (A, B, C, D, EXPIRE, FRESH, App, AtMost, CannotAsk, Ended, OneOf, Place,
                     Question, Unseen, check, environment, kernel, mount, mounts, must_mount,
                     report, rows, serve, servers, sh, teardown, umount, verdict, wait_for, wire)

FORKS = "/m/.branches/cp"


# ---- the worlds ----

class Forks:
    """A serves a volume at /; a mkdir in .branches/cp makes a fork, which B
    serves at /.volumes/U<n>."""

    def __init__(self):
        volume = Node(fsid=1)
        volume.add("file", Node("f", 1, b"hello\n"))
        self.cp = volume.add(".branches", Node(fsid=1)).add("cp", Node(fsid=1))
        root = Node(fsid=9)
        self.volumes = root.add(".volumes", Node(fsid=9))
        self.last = 10
        self.a, self.b = serve(A, volume), serve(B, root)
        self.a.mk = self.make

    def make(self, cur, name):
        if cur is not self.cp:
            return cur.add(name, Node(fsid=cur.fsid))
        self.last += 1
        n = self.last
        fork = self.volumes.add(f"U{n}", Node(fsid=n))
        fork.add("hello", Node("f", n, f"from fork {name}\n".encode()))
        entry = Node(fsid=n, mounted_on=5000 + n)
        entry.moved = ("/", [(B, f"/.volumes/U{n}")])
        return cur.add(name, entry)


def volumes(count, known=False, at=(A, B)):
    """A and B can both serve the volumes v0, v1 and so on, each with the files
    f and g. `known`: B has the open files of A, as after a move with state."""
    vs = [Node(fsid=20 + i) for i in range(count)]
    for v in vs:
        for name in "fg":
            v.add(name, Node("f", v.fsid, b"0123456789\n"))

    def root():
        r = Node(fsid=9)
        r.ch = {f"v{i}": v for i, v in enumerate(vs)}
        return r
    nodes = [serve(ip, root()) for ip in at]
    for node in nodes:
        node.badstate = EXPIRED
        if known:
            node.state = nodes[0].state
    return nodes


def move(source, i, target):
    source.movedfs[20 + i] = (f"/v{i}", [(target.ip, f"/v{i}")])


def single():
    """One server with the files f, g, h and k in its root."""
    v = Node(fsid=5)
    for name in "fghk":
        v.add(name, Node("f", 5, b"0123456789\n"))
    return serve(A, v)


def source_of(at):
    """The server that /proc/mounts names, and the address that is used."""
    with open("/proc/mounts") as f:
        for line in f:
            source, where, _, options = line.split()[:4]
            if where == at:
                return source, re.search(r"\baddr=([^,]*)", options)[1]
    return None, None


def connects(ip, mark=0):
    return [int(r.ops[0].detail) for r in wire.since(mark) if r.kind == "connect" and r.server == ip]


# ---- F: forks and mkdir ----

def f1():
    w = Forks()
    must_mount(f"{A}:/")
    check("F1", "status of mkdir", sh(f"mkdir {FORKS}/x").returncode, 0)
    check("F1", "its CREATE gets a handle and attributes",
          wire.count(lambda r: has(r, "CREATE") and [o.status for o in r.ops] == [0] * 4), 1)
    check("F1", "MOVED after mkdir", wire.count(lambda r: any(o.status == MOVED for o in r.ops)), 0)
    check("F1", "connections to the node of the fork after mkdir", len(connects(B)), 0)
    mark = wire.mark()
    check("F1", "ls of the new fork", sh(f"ls {FORKS}/x").stdout, "hello\n")
    seen = [next((o.name for o in r.ops if o.status == MOVED), None)
            or ("locations" if has(r, "GETATTR", detail="locations") else None)
            or ("connect" if r.kind == "connect" else None) for r in wire.since(mark)]
    order = [s for i, s in enumerate(seen) if s and s not in seen[:i]]
    check("F1", "what the client does then", order, ["GETFH", "locations", "connect"])
    check("F1", "connections to the node of the fork", len(connects(B)), 1)
    check("F1", "what is mounted", source_of(f"{FORKS}/x"), (f"{B}:/.volumes/U11", B))


def f2():
    w = Forks()
    w.make(w.cp, "x")
    status, _ = mount(f"{A}:/.branches/cp/x")
    check("F2", "mount of the whole path, with fl_root /", status, 0)
    check("F2", "what it mounts", source_of("/m")[0], f"{B}:/.volumes/U11")
    check("F2", "a file in it", sh("cat /m/hello").stdout, "from fork x\n")


OPENS = [   # how a fork is named, and whether that opens it
    ("stat {}", False), ("ls -ld {}", False), ("test -d {}", False),
    ("python3 -c 'import os,sys; assert os.path.isdir(sys.argv[1])' {}", False),
    ("mkdir -p {}", False), ("ls " + FORKS, False), ("ls -l " + FORKS, False),
    ("ls {}", True), ("ls -l {}", True), ("ls -la {}", True), ("du -s {}", True),
    ("find {}", True), ("tar cf /tmp/t.tar {}", True), ("cp -a {} /tmp/copy", True),
]
RECURSIVE = ["ls -lR {}", "find {}", "find {} -xdev", "du -s {}", "du -sx {}",
             "cp -a {} /tmp/copy", "rsync -a {} /tmp/copy"]


def f3():
    Forks()
    must_mount(f"{A}:/")
    for i, (tool, opens) in enumerate(OPENS):
        fork = f"{FORKS}/t{i}"
        sh(f"rm -rf /tmp/copy; mkdir {fork}")
        status = sh(tool.format(fork)).returncode
        check("F3", f"`{tool.format('x').replace(FORKS, '.')}` opens the fork",
              (status, fork in mounts()), (0, opens))
    for i, (tool, sent) in enumerate((("mkdir -m 700", True), ("install -d -m 700", True),
                                      ("install -d", False))):   # a fork has the mode 755
        mark, fork = wire.mark(), f"{FORKS}/m{i}"
        status = sh(f"{tool} {fork}").returncode
        chmod = wire.count(lambda r: has(r, "SETATTR", server=B), mark) > 0
        check("F3", f"`{tool} x` opens the fork, and its chmod goes there",
              (status, fork in mounts(), chmod), (0, True, sent))
    sh(f"mkdir {FORKS}/last")
    forks = len(OPENS) + 4
    for tool in RECURSIVE:
        for at in mounts(FORKS):
            umount(at)
        sh("rm -rf /tmp/copy")
        before = len(mounts(FORKS))
        sh(tool.format("/m/.branches"))
        check("F3", f"forks that `{tool.format('.branches')}` opens, of {forks}",
              (before, len(mounts(FORKS))), (0, forks))


def f4():
    Forks()
    must_mount(f"{A}:/")
    sh(f"mkdir {FORKS}/x")
    first = sh(f"rsync -a {FORKS}/x /tmp/f4")
    check("F4", "rsync -a of a fork that was never opened",
          (first.returncode, "Too many levels of symbolic links" in first.stderr), (23, True))
    check("F4", "the fork is mounted all the same", f"{FORKS}/x" in mounts(), True)
    check("F4", "a second rsync -a", sh(f"rsync -a {FORKS}/x /tmp/f4").returncode, 0)


def f5():
    w = Forks()
    must_mount(f"{A}:/", extra=FRESH)
    for atomic in (1, 0):
        w.a.atomic = atomic
        x, y = f"{FORKS}/x{atomic}", f"{FORKS}/y{atomic}"
        for fork in (x, y):
            sh(f"mkdir {fork}; cat {fork}/hello")

        def entered():
            return sum(fork in mounts() for fork in (x, y))
        seen = [entered()]
        for other in range(3):
            w.make(w.cp, f"other{atomic}{other}")
            time.sleep(EXPIRE)
            sh(f"ls {FORKS}")
            seen.append(entered())
            sh(f"stat {x} {y}")
            seen.append(entered())
            read = sh(f"cat {x}/hello {y}/hello").stdout
            seen.append(entered() if read.count("from fork") == 2 else read)
        check("F5", f"two forks, mounted at first, then after ls, stat and cat for each of three "
              f"names that another host adds (atomic={atomic})", seen, [2, 2, 0, 2, 2, 2, 2, 2, 2, 2])
    fork = f"{FORKS}/z"
    os.makedirs("/w", exist_ok=True)
    sh(f"mkdir {fork}; cat {fork}/hello; mount --bind {fork} /w")
    app = App()
    app.do(f"os.chdir({fork!r})")
    app.open("f", "hello")
    pwd = "subprocess.run('/bin/pwd', stdout=-3, stderr=-3).returncode"
    check("F5", "status of /bin/pwd in a program inside", app.do(pwd), "0")
    w.make(w.cp, "another")
    time.sleep(EXPIRE)
    sh(f"stat {fork}")
    check("F5", "the fork is unmounted under the program", fork in mounts(), False)
    check("F5", "status of /bin/pwd then", app.do(pwd), "1")
    check("F5", "its open file", app.do("os.pread(f, 9, 0)"), "b'from fork'")
    check("F5", "its relative paths", app.do("os.listdir('.')"), "['hello']")
    check("F5", "a bind mount of the fork", sh("cat /w/hello").stdout, "from fork z\n")
    sh(f"cat {fork}/hello")
    check("F5", "the next use of the path mounts it", fork in mounts(), True)
    check("F5", "status of /bin/pwd in the program that stayed inside", app.do(pwd), "1")
    app.do(f"os.chdir({fork!r})")
    check("F5", "status of /bin/pwd after a cd to the path", app.do(pwd), "0")


def f6():
    Forks()
    must_mount(f"{A}:/")
    x, y = f"{FORKS}/x", f"{FORKS}/y"
    sh(f"mkdir {x} {y}; cat {x}/hello")

    def rmdir(path):
        mark = wire.mark()
        done = sh(f"rmdir {path}")
        return (done.returncode, "busy" in done.stderr,
                wire.count(lambda r: has(r, "REMOVE"), mark))
    check("F6", "rmdir of an entered fork: status, busy, REMOVE sent", rmdir(x), (1, True, 0))
    sh(f"umount {x}")
    check("F6", "rmdir after umount", rmdir(x), (0, False, 1))
    check("F6", "rmdir of a fork that was never entered", rmdir(y), (0, False, 1))


def f7():
    Forks()
    must_mount(f"{A}:/")
    sh("mount --make-rshared /")
    for how, outside in (("private", 0), ("slave", 0), ("shared", 2)):
        names = [f"{how}{i}" for i in range(4)]
        sh("mkdir " + " ".join(f"{FORKS}/{n}" for n in names))
        place = Place(how, "/m", "/w")

        def inside(name, *wrap):
            return place.sh(f"ls /w/.branches/cp/{name}", *wrap).stdout
        check("F7", f"a program in a container ({how}) opens a fork",
              (place.ready, inside(names[0])), (True, "hello\n"))
        seen = sum(at.endswith("/" + names[0]) for at in mounts())
        check("F7", "mounts of it outside", seen, outside)
        user = ["setpriv", "--reuid", "1000", "--regid", "1000", "--clear-groups",
                "--bounding-set=-all"]
        check("F7", "a user without capabilities opens one", inside(names[1], *user), "hello\n")
        sh(f"ls {FORKS}/{names[2]}")
        check("F7", "one that was opened outside", inside(names[2]), "hello\n")
        # Not at /w: with shared propagation that would cover /m too.
        given = Place(how, f"{FORKS}/{names[2]}", "/given")
        check("F7", "an opened fork as the only thing of a container",
              given.sh("cat /given/hello").stdout, f"from fork {names[2]}\n")
        given = Place(how, f"{FORKS}/{names[3]}", "/unopened")
        check("F7", "the same with a fork that nobody has opened",
              given.sh("cat /unopened/hello").stdout, f"from fork {names[3]}\n")
    sh(f"mkdir {FORKS}/net {FORKS}/user")
    check("F7", "a program without any network opens a fork",
          sh(["unshare", "-n", "-m", "ls", f"{FORKS}/net"]).stdout, "hello\n")
    check("F7", "a program in a user namespace of its own",
          sh(["unshare", "-U", "-r", "-m", "-n", "ls", f"{FORKS}/user"]).stdout, "hello\n")


def f8():
    Forks()
    must_mount(f"{A}:/")
    sh(f"mkdir {FORKS}/x {FORKS}/y")

    def entry(name):
        mark = wire.mark()
        sh(f"ls {FORKS}/{name}")
        return [wire.count(lambda r: r.server == ip and r.kind in ("compound", "null"), mark)
                for ip in (A, B)]
    for name, what, seen in (("x", "a node that is new to the host", (4, 30)),
                             ("y", "a known node", (4, 20))):
        at_parent, at_fork = entry(name)
        check("F8", f"requests of a first entry at the parent's node ({what})", at_parent,
              AtMost(2 * seen[0]))
        check("F8", "the same at the node of the fork", at_fork, AtMost(2 * seen[1]))


LATER = [   # uses of a fork whose attributes are old, and a word of the right answer
    ("stat {}", "directory"), ("ls -ld {}", "drwx"), ("test -d {} && echo yes", "yes"),
    ("ls -l " + FORKS, "drwx"), ("ls {}", "hello"), ("cat {}/hello", "from fork"),
]


def f9():
    def works(tool, word, fork):
        done = sh(tool.format(fork))
        return done.returncode == 0 and word in done.stdout

    def old_forks(names):
        """Forks that this host made, with attributes that are no longer
        believed."""
        w = Forks()
        must_mount(f"{A}:/", extra=FRESH)
        sh("mkdir " + " ".join(f"{FORKS}/{n}" for n in names))
        time.sleep(EXPIRE)
        return w

    def asked(mark):
        """How often GETATTR with such a handle got MOVED."""
        return wire.count(lambda r: has(r, "PUTFH", server=A)
                          and has(r, "GETATTR", MOVED), mark)
    w = old_forks([f"t{i}" for i in range(len(LATER))])
    mark = wire.mark()
    for i, (tool, word) in enumerate(LATER):
        fork = f"{FORKS}/t{i}"
        check("F9", f"the handle of CREATE gives attributes: `{tool.format('x').replace(FORKS, '.')}`"
              " later, and whether x is mounted", (works(tool, word, fork), fork in mounts()),
              (True, i >= 4))
    check("F9", "GETATTR that got MOVED", asked(mark), 0)
    again()
    # Each in a world of its own, since the client begins to move the mount.
    for tool, word in LATER[:5]:
        w = old_forks(["x"])
        w.a.entry_moved = True
        mark = wire.mark()
        check("F9", f"the handle of CREATE gives MOVED: `{tool.format('x').replace(FORKS, '.')}` later",
              (works(tool, word, f"{FORKS}/x"), asked(mark) > 0), (False, True))
        again()

    def forget(server, op, r, cx):
        if op == OPS["PUTFH"] and (node := server.root.find(r.op())) and node.moved:
            return STALE, b""
    w = old_forks(["x"])
    w.a.hook = forget
    check("F9", "the handle of CREATE is STALE: stat", works(*LATER[0], f"{FORKS}/x"), True)
    check("F9", "ls", works(*LATER[4], f"{FORKS}/x"), True)
    w.make(w.cp, "other")
    time.sleep(EXPIRE)
    check("F9", "stat after another host has added a name", works(*LATER[0], f"{FORKS}/x"),
          True)
    again()
    old_forks(["x"])
    mark = wire.mark()
    status = sh(f"chmod 700 {FORKS}/x").returncode
    sent = [wire.count(lambda r: has(r, "PUTFH", server=ip) and has(r, "SETATTR"), mark)
            for ip in (A, B)]
    check("F9", "chmod of a fork that is not open: status, SETATTR at the node of the parent, "
          "at that of the fork", (status, *sent), (1, 1, 0))


# ---- R: referrals ----

def chain(n):
    """/x is referred n times, from each server to the next."""
    volume = Node(fsid=50)
    volume.add("hello", Node("f", 50, b"hi\n"))
    for i, ip in enumerate((A, B, C, D)[:n + 1]):
        root = Node(fsid=100 + i)
        if i < n:
            x = root.add("x", Node(fsid=50, mounted_on=77))
            x.moved = ("/", [((A, B, C, D)[i + 1], "/x")])
        else:
            root.ch["x"] = volume
        serve(ip, root)


def r1():
    loop = "Too many levels of symbolic links"
    for n, walked, whole in ((1, "hi", "hi"), (2, "hi", loop), (3, loop, loop)):
        chain(n)
        must_mount(f"{A}:/")
        done = sh("cat /m/x/hello")
        check("R1", f"a name that is referred {n} times, from a mounted volume",
              loop if loop in done.stderr else done.stdout.strip(), walked)
        again()
        chain(n)
        status, said = mount(f"{A}:/x")
        check("R1", "the same path in a mount command",
              loop if loop in said else sh("cat /m/hello").stdout.strip(), whole)
        again()

    def nested():
        # Each fork holds a referral to the next. Level 4 is on A again.
        roots = [Node(fsid=100 + i) for i in range(4)]
        places = [r.add(".volumes", Node(fsid=r.fsid)) for r in roots]
        for i in range(5):
            u = places[i % 4].add(f"U{i}", Node(fsid=200 + i))
            u.add("hello", Node("f", 200 + i, f"level {i}\n".encode()))
            if i < 4:
                k = u.add("b", Node(fsid=200 + i)).add("k", Node(fsid=201 + i, mounted_on=9))
                k.moved = ("/", [((A, B, C, D)[(i + 1) % 4], f"/.volumes/U{i + 1}")])
        for ip, root in zip((A, B, C, D), roots):
            serve(ip, root)
    nested()
    must_mount(f"{A}:/.volumes/U0")
    check("R1", "forks four deep, walked", sh("cat /m" + "/b/k" * 4 + "/hello").stdout, "level 4\n")
    again()
    nested()
    mount(f"{A}:/.volumes/U0" + "/b/k" * 4)
    check("R1", "the same path in a mount command", sh("cat /m/hello").stdout, "level 4\n")


def again():
    """Between two parts of a question: new servers, a client that has
    forgotten the old ones."""
    if not teardown():
        raise Ended("a mount or a connection stays")


def r2():
    for opened, known in ((False, False), (True, False), (True, True)):
        what = "no open file" if not opened else \
            f"an open file that the target {'knows' if known else 'does not know'}"
        a, b = volumes(1, known)
        must_mount(f"{A}:/v0", extra=FRESH)
        app = App()
        if opened:
            app.open("f", "/m/f")
        else:
            sh("cat /m/f")
        move(a, 0, b)
        time.sleep(EXPIRE)
        mark = wire.mark()
        if opened:
            check("R2", f"a mounted volume moves, with {what}: write and fsync of it",
                  (app.do("os.pwrite(f, b'X', 0)"), app.do("os.fsync(f)")), ("1", "None"))
            check("R2", "what it reads then", app.do("os.pread(f, 20, 0)"), repr(b"X123456789\n"))
            check("R2", "the client had to open it again by name",
                  wire.count(lambda r: has(r, "OPEN", 0, "f", B), mark) > 0, not known)
            check("R2", "another file by name", sh("cat /m/g").stdout, "0123456789\n")
        else:
            check("R2", f"a mounted volume moves, with {what}: a file by name",
                  sh("cat /m/f").stdout, "0123456789\n")
        check("R2", "the client asks for the place and renews",
              wire.count(lambda r: has(r, "GETATTR", detail="locations", server=A)
                         and has(r, "RENEW"), mark), 1)
        check("R2", "it registers at the target",
              wire.count(lambda r: has(r, "SETCLIENTID", server=B), mark) > 0, True)
        check("R2", "the connection to the old node is closed",
              wait_for(lambda: not a.conns, 30), True)
        check("R2", "/proc/mounts names the old node, addr= the new one", source_of("/m"),
              (f"{A}:/v0", B))
        again()
    a, b = volumes(1)
    must_mount(f"{A}:/v0", extra=FRESH)
    app = App()
    app.open("f", "/m/f")
    left = [3]

    def delay(server, op, r, cx):
        if op == OPS["GETATTR"] and cx.absent and FS_LOCATIONS in mask(r) and left[0]:
            left[0] -= 1
            return DELAY, b""
    a.hook = delay
    move(a, 0, b)
    time.sleep(EXPIRE)
    check("R2", "the place is answered with DELAY three times: stat of the open file",
          (app.do("os.fstat(f).st_size"), left[0]), ("11", 0))


def r3():
    a, b = volumes(5)
    for i in range(4):
        must_mount(f"{A}:/v{i}", f"/m{i}", FRESH)
    must_mount(f"{B}:/v4", "/m4", FRESH)
    check("R3", "connections at A with four volumes and at B with one",
          (len(a.conns), len(b.conns)), (1, 1))
    mark = wire.mark()
    for i in range(4):
        move(a, i, b)
    time.sleep(EXPIRE)
    sh("cat /m0/f /m1/f /m2/f /m3/f")
    check("R3", "connections at B after the four have moved there", len(b.conns), 5)
    check("R3", "the new ones come from a port above 1023",
          [p > 1023 for p in connects(B, mark)], [True] * 4)
    time.sleep(EXPIRE)
    sh("cat /m?/f")
    check("R3", "connections at B later", len(b.conns), 5)
    for i in range(4):
        umount(f"/m{i}")
    check("R3", "connections at B without the four", wait_for(lambda: len(b.conns) == 1, 30), True)


def r4():
    w = Forks()
    must_mount(f"{A}:/")
    sh(f"mkdir {FORKS}/x; cat {FORKS}/x/hello")
    umount(f"{FORKS}/x")
    check("R4", "the connection goes with the last mount of a node",
          (wait_for(lambda: not w.b.conns, 30), len(w.a.conns)), (True, 1))


def r4_long():
    w = Forks()
    must_mount(f"{A}:/")
    sh(f"mkdir {FORKS}/x; cat {FORKS}/x/hello")
    start = time.monotonic()
    gone = wait_for(lambda: not w.b.conns, 2000)
    print(f"R4  an unused fork was unmounted after {time.monotonic() - start:.0f} s", flush=True)
    check("R4", "a fork that nobody uses is unmounted within 2000 s",
          (gone, len(mounts(FORKS)), len(w.a.conns)), (True, 0, 1))
    check("R4", "and can be entered again", sh(f"cat {FORKS}/x/hello").stdout, "from fork x\n")


def r5():
    a, b = volumes(1)
    must_mount(f"{A}:/v0", extra=FRESH)
    app = App()
    app.open("f", "/m/f")
    b.stop()
    move(a, 0, b)
    time.sleep(EXPIRE)
    check("R5", "the target does not answer: stat (soft mount)",
          app.do("os.stat('/m/f').st_size", 100), "ERR EIO")
    written = app.do("os.write(f, b'A')", 100)
    if written == "1":
        written = app.do("os.fsync(f)", 100)
    check("R5", "a write or its fsync", written, "ERR EIO")
    b.start()
    check("R5", "the target answers: stat",
          wait_for(lambda: app.do("os.stat('/m/f').st_size", 100) == "11", 100), True)
    check("R5", "the same open file", app.do("os.pread(f, 3, 0)", 100), "b'012'")


def circle(n, apart=False):
    """n volumes of one host, each on a node of its own and open, move to the
    next node of a circle and are then used. For two nodes they change places."""
    nodes = volumes(n, at=(A, B, C)[:n])
    users = []
    for i, node in enumerate(nodes):
        must_mount(f"{node.ip}:/v{i}", f"/m{i}", FRESH)
        users.append(App())
        users[i].open("f", f"/m{i}/f")
    for i, node in enumerate(nodes):
        move(node, i, nodes[(i + 1) % n])
    time.sleep(EXPIRE)
    for i, user in enumerate(users):
        user.start(f"os.stat('/m{i}/f').st_size")
        if apart:
            user.end()
            time.sleep(0.5)
    return users


def r6():
    users = circle(2, apart=True)
    check("R6", "two volumes change places, used one after the other: the second", users[1].end(),
          "11")
    again()
    at_once("R6", "used at the same moment: both programs", 2, ("HANGS", "HANGS"),
            kernel() >= (7,))   # 6.8 let go; what is between them was not asked


def r8():
    at_once("R8", "three volumes move in a circle over three nodes, used at the same moment: "
            "the programs", 3, *((("HANGS",) * 3, True) if kernel() >= (7,) else
                                 (Unseen(("HANGS",) * 3), Unseen(False))))


def at_once(id, what, n, want, after):
    """Can leave programs that hang in the kernel, whatever is done."""
    users = circle(n)
    end = time.monotonic() + 15
    got = tuple(u.end(max(0.1, end - time.monotonic())) for u in users)
    check(id, f"{what} for 15 s", got, want)
    for i in range(n):
        umount(f"/m{i}")
    check(id, "one still hangs after umount -f", "HANGS" in [u.end() for u in users], after)


def r7():
    for stays in (False, True):   # another volume of the host, at A
        a, b = volumes(2, known=True)
        a.lease = b.lease = 6
        must_mount(f"{A}:/v0", extra=FRESH)
        app = App()
        app.open("f", "/m/f")
        app.do("fcntl.lockf(f, fcntl.LOCK_EX)")
        if stays:
            must_mount(f"{A}:/v1", "/n", FRESH)
            app.open("g", "/n/g")
        move(a, 0, b)
        time.sleep(EXPIRE)
        app.do("os.stat('/m/f').st_size")
        names = [next(o.detail for r in wire.since() if r.server == ip for o in r.ops
                      if o.name == "SETCLIENTID") for ip in (A, B)]
        print(f"R7  the client calls itself {names[0]!r} at A and {names[1]!r} at B", flush=True)
        check("R7", "the name at the target is another one", names[0] != names[1], True)
        mark = wire.mark()
        time.sleep(14)
        renewed = [(r.server, o.detail) for r in wire.since(mark) for o in r.ops
                   if o.name == "RENEW"]
        check("R7", "who is renewed in 14 s without use, with a lease of 6 s"
              + (", if the host has another volume at A" if stays else ""), sorted(set(renewed)),
              [(A, "own"), (B, "own")] if stays else [(B, "own")])
        check("R7", "a write under the lock that came with the volume",
              (app.do("os.write(f, b'B')"), app.do("os.fsync(f)")), ("1", "None"))
        again()
        wire.clear()   # the names are looked for from the start


# ---- L: restart, and a local log that is lost ----

def l1():
    a = single()
    must_mount(f"{A}:/")
    left = [3]

    def delay(server, op, r, cx):
        if op == OPS["CREATE"] and left[0]:
            left[0] -= 1
            return DELAY, b""

    def numbers(mark):
        return [r.xid for r in wire.since(mark) if has(r, "CREATE")]
    a.hook = delay
    mark = wire.mark()
    sh("mkdir /m/d1")
    sent = numbers(mark)
    check("L1", "CREATE after DELAY three times: requests, different numbers",
          (len(sent), len(set(sent))), (4, 4))
    lost = []

    def lose(server, op, r, cx):
        if op == OPS["CREATE"]:
            server.hook = None
            pos = r.pos
            server.op_create(r, cx)
            r.pos = pos
            lost.append(server)
            return None, b""
    a.hook = lose
    mark = wire.mark()
    app = App()
    app.start("os.mkdir('/m/d2')")
    wait_for(lambda: lost, 30)
    a.restart(grace=False)
    check("L1", "mkdir whose reply was lost, at a server that has forgotten it", app.end(),
          "ERR EEXIST")
    sent = numbers(mark)
    check("L1", "its CREATE comes again with the same number", (len(sent), len(set(sent))), (2, 1))


def l2():
    for error, open_in_grace, waits in ((NO_GRACE, False, True), (NO_GRACE, True, False),
                                        (RECLAIM_BAD, False, False),
                                        (RECLAIM_CONFLICT, False, False)):
        what = NAME_OF_ERROR[error] + (", OPEN by name in grace" if open_in_grace else "")
        a = single()
        a.nolocks, a.open_in_grace = error, open_in_grace
        must_mount(f"{A}:/", extra=FRESH)
        holder, other = App(), App()
        holder.open("f", "/m/f")
        for expr in ("fcntl.lockf(f, fcntl.LOCK_EX)", "os.write(f, b'A')", "os.fsync(f)"):
            holder.do(expr)
        other.open("g", "/m/g")
        mark = wire.mark()
        a.restart(grace=True)
        other.start("(os.write(g, b'B'), os.fsync(g))")
        wait_for(lambda: wire.count(lambda r: has(r, "LOCK", error), mark), 60)
        if waits:
            wait_for(lambda: wire.count(lambda r: has(r, "OPEN", fake.GRACE, "f"), mark) > 2, 60)
            answer = other.end(0.5)
        else:
            answer = other.end(60)
        check("L2", f"reclaim of a lock gets {what}: another file of the host during grace", answer,
              "HANGS" if waits else "(1, None)")
        if waits:
            a.grace = False
            check("L2", "that file after the grace period", other.end(), "(1, None)")
        first = holder.do("os.write(f, b'B')"), holder.do("os.fsync(f)")
        check("L2", "the holder writes", first[1] if first[0] == "1" else first[0], "ERR EIO")
        check("L2", "the holder reads", holder.do("os.pread(f, 5, 0)"), "ERR EIO")
        check("L2", "the holder writes again", holder.do("os.write(f, b'C')"), "ERR EIO")
        check("L2", "the holder closes", holder.do("os.close(f)"), "None")
        a.grace = False
        holder.open("f", "/m/f")
        check("L2", "a new lock", holder.do("fcntl.lockf(f, fcntl.LOCK_EX)"), "None")
        again()


def l3():
    a = single()
    must_mount(f"{A}:/", extra=FRESH)
    app = App()
    for name in "hk":
        app.open(name, f"/m/{name}")
        app.do(f"os.pread({name}, 20, 0)")
    a.root.ch["h"].data = bytearray(b"012")
    a.root.ch["h"].change += 1
    del a.root.ch["k"]
    a.restart(grace=True)
    time.sleep(EXPIRE)
    check("L3", "an open file is shorter after the restart",
          (app.do("os.fstat(h).st_size"), app.do("os.pread(h, 20, 0)")), ("3", "b'012'"))
    check("L3", "an open file is gone", app.do("os.pread(k, 5, 0)"), "ERR ESTALE")
    a.grace = False
    check("L3", "the same by name", app.open("k", "/m/k"), "ERR ENOENT")


def l4():
    for error in (EXPIRED, BAD_STATEID, STALE_STATEID):
        name = NAME_OF_ERROR[error]
        a, b = volumes(1)
        b.badstate = error
        must_mount(f"{A}:/v0", extra=FRESH)
        holder, other = App(), App()
        holder.open("f", "/m/f")
        for expr in ("fcntl.lockf(f, fcntl.LOCK_EX)", "os.write(f, b'A')", "os.fsync(f)"):
            holder.do(expr)
        other.open("g", "/m/g")
        move(a, 0, b)
        time.sleep(EXPIRE)
        if error != STALE_STATEID:
            check("L4", f"a target answers {name}: an open file without a lock",
                  (other.do("os.write(g, b'B')"), other.do("os.fsync(g)")), ("1", "None"))
            first = holder.do("os.write(f, b'B')"), holder.do("os.fsync(f)")
            check("L4", "the locked file", first[1] if first[0] == "1" else first[0], "ERR EIO")
        else:
            before = wire.total
            holder.start("(os.write(f, b'B'), os.fsync(f))")
            many = wait_for(lambda: wire.total > before + 1000, 60)
            check("L4", f"a target answers {name}: 1000 requests and no end",
                  (many, holder.end(0.1)), (True, "HANGS"))
            b.badstate = EXPIRED   # or the client never stops
            check("L4", "then EXPIRED ends it", holder.end(), "ERR EIO")
        again()


# ---- T: TLS ----

MTLS = ",xprtsec=mtls"
daemon = []


def tls_world():
    """A refers /x to B. Both speak TLS and want a certificate."""
    volume = Node(fsid=5)
    volume.add("hello", Node("f", 5, b"hi\n"))
    root, other = Node(fsid=9), Node(fsid=8)
    root.add("x", Node(fsid=5, mounted_on=7)).moved = ("/", [(B, "/x")])
    root.add("f", Node("f", 9, b"0123456789"))
    other.ch["x"] = volume
    return serve(A, root, tls=tls.context("nodeA")), serve(B, other, tls=tls.context("nodeB"))


def tls_ready():
    """Starts tlshd once, and waits until the kernel knows it."""
    if daemon:
        return
    started = tls.start_tlshd()
    if not started:
        raise CannotAsk("tlshd does not run")
    daemon.append(started)
    tls_world()
    said = []

    def mounted():
        said.append(mount(f"{A}:/", extra=MTLS))
        return said[-1][0] == 0 or "No such process" not in said[-1][1]
    wait_for(mounted, 20)
    if said[-1][0]:
        raise CannotAsk(f"no mount with xprtsec=mtls: {said[-1][1]}")
    again()


def handshakes(ip):
    """What the server knows of each client whose certificate it accepted."""
    return [{o.name: o.detail for o in r.ops} for r in wire.since()
            if r.kind == "tls" and r.server == ip and r.ops[0].name == "version"]


def t1():
    tls_ready()
    tls_world()
    must_mount(f"{A}:/", extra=MTLS)
    check("T1", "a file behind a referral, with xprtsec=mtls", sh("cat /m/x/hello").stdout, "hi\n")
    want = [{"version": "TLSv1.3", "client": "host7", "alpn": "None"}]
    check("T1", "TLS at A", handshakes(A), want)
    check("T1", "TLS at B, over the referral", handshakes(B), want)
    again()
    tls_world()
    must_mount(f"{A}:/")
    sh("cat /m/x/hello")
    check("T1", "STARTTLS over a referral from a mount without TLS",
          wire.count(lambda r: r.kind == "null" and r.ops[0].detail == "7"), 2)


def t2():
    if not daemon:
        tls_world()
        status, said = mount(f"{A}:/", extra=MTLS)
        check("T2", "mount without tlshd", (status, "No such process" in said), (32, True))
        again()
    tls_ready()
    denied = "ERR EACCES"
    # Where the server ends the handshake, the error depends on how far the
    # client has come, and so does the number of times it tries.
    for what, answer, want in (
            ("a certificate of an unknown CA", lambda: tls.context("stranger"), denied),
            ("a certificate for another address", lambda: tls.context("elsewhere"), denied),
            ("no TLS", lambda: None, denied),
            ("refuses the host", lambda: tls.context("nodeB", "unknown-ca"),
             OneOf(denied, "ERR ECONNRESET", "ERR EIO")),
            ("cuts the handshake", lambda: "cut",
             OneOf(denied, "ERR EINVAL", "ERR ETIMEDOUT", "ERR EIO"))):
        _, b = tls_world()
        b.tls = answer()
        must_mount(f"{A}:/", extra=MTLS)
        mark = wire.mark()
        check("T2", f"the node of a referral: {what}", App().do("os.listdir('/m/x')", 120), want)
        print(f"T2  it was asked {len(connects(B, mark))} times", flush=True)
        again()


def t3():
    tls_ready()
    for hard in (False, True):
        kind = "hard" if hard else "soft"
        a, _ = tls_world()
        must_mount(f"{A}:/", extra=MTLS + FRESH, hard=hard)
        app = App()
        app.open("f", "/m/f")
        app.do("os.pread(f, 3, 0)")
        # Let in, and told ACCESS: what the access design does with a stranger.
        a.hook = lambda server, op, r, cx: None if op in (OPS["PUTFH"], OPS["RENEW"]) else (ACCESS, b"")
        check("T3", f"a mounted host gets ACCESS ({kind} mount): write and fsync",
              (app.do("os.write(f, b'A')"), app.do("os.fsync(f)")), ("1", "ERR EACCES"))
        a.hook = None
        check("T3", "then it is allowed again: the same open file",
              (app.do("os.pwrite(f, b'B', 1)"), app.do("os.fsync(f)")), ("1", "None"))
        check("T3", "the write that failed is lost", bytes(a.root.ch["f"].data), b"0B23456789")
        # Refused in the handshake.
        a.stop()
        a.tls = tls.context("nodeA", "unknown-ca")
        a.start()
        time.sleep(EXPIRE)
        app.do("os.pwrite(f, b'C', 2)")
        got = app.do("os.fsync(f)", 15)
        check("T3", f"A refuses the host in the handshake ({kind} mount): fsync", got,
              OneOf("ERR EACCES", "HANGS"))
        a.tls = tls.context("nodeA")
        if got == "HANGS":
            # One time in about seven: the client takes the connection for
            # good, and a thread of the kernel is busy with it.
            check("T3", "A accepts the host again, and the program", app.end(15), "HANGS")
            umount("/m")
            check("T3", "umount -f ends the request", app.end(60) != "HANGS", True)
        else:
            check("T3", "A accepts the host again: stat",
                  wait_for(lambda: app.do("os.stat('/m/f').st_size") == "10", 60), True)
            check("T3", "the same open file",
                  (app.do("os.pwrite(f, b'D', 3)"), app.do("os.fsync(f)")), ("1", "None"))
        again()


QUESTIONS = [
    Question("F1", "F", "What does mkdir of a fork do, and the first use of it?", "V4.5 V4.13", f1),
    Question("F2", "F", "Can a fork be anywhere on another node?", "V4.5 V4.7", f2),
    Question("F3", "F", "Which programs open a fork?", "V2.5 V4.7 V4.13", f3),
    Question("F4", "F", "Can rsync begin at a fork?", "V4.13", f4),
    Question("F5", "F", "What if another host adds a name beside a fork?", "V4.13", f5),
    Question("F6", "F", "When does rmdir of a fork reach the server?", "V4.13", f6),
    Question("F7", "F", "Can a container open a fork?", "V4.13 K8", f7),
    Question("F8", "F", "What does a first entry cost?", "V4.13 4.20", f8),
    Question("F9", "F", "What may the handle of CREATE answer later?", "V4.5 V4.7 V4.13", f9),
    Question("R1", "R", "How many referrals in a row are followed?", "4.16 4.17 V4.7", r1),
    Question("R2", "R", "Is a mounted volume followed to another node?", "4.16 4.22 6.5", r2),
    Question("R3", "R", "How many connections do moved volumes need?", "4.16 4.20 4.22", r3),
    Question("R4", "R", "When does a connection end?", "4.16 4.20", r4),
    Question("R4", "R", "When is an unused fork unmounted?", "4.20", r4_long, long=True),
    Question("R5", "R", "What if the target of a move does not answer?", "4.22 6.5", r5),
    Question("R7", "R", "What keeps state alive that came with a volume?", "4.9 4.10 6.5", r7),
    Question("L1", "L", "With what number is a mkdir repeated?", "3.36 V3.7 V4.13", l1),
    Question("L2", "L", "What does a refused reclaim of a lock do?", "3.36 4.10", l2),
    Question("L3", "L", "What if an open file is shorter or gone?", "3.36", l3),
    Question("L4", "L", "What if a target does not know a lock?", "4.10 6.4 6.5", l4),
    Question("T2", "T", "What does a failed handshake look like?", "K1 7.8", t2, tls=True),
    Question("T1", "T", "Do TLS and the certificate survive a referral?", "K1", t1, tls=True),
    Question("T3", "T", "What if a mounted host is refused?", "K1 K7", t3, tls=True),
    # Last, since nothing can be asked after a hang that stays.
    Question("R6", "R", "What if two volumes change places?", "4.16 4.22 6.5 6.7", r6),
    Question("R8", "R", "What if three volumes move in a circle?", "4.16 4.22 6.5 6.7", r8),
]


def first_mount():
    """Whether this kernel has the client at all."""
    single()
    must_mount(f"{A}:/")
    if sh("cat /m/f").stdout != "0123456789\n":
        raise CannotAsk("a file on a plain mount cannot be read")


def ask(q):
    """Puts one question. Returns why it could not be put, or None."""
    print(f"\n{q.id}  {q.text} ({q.used_by})", flush=True)
    wire.clear()
    wire.note(f"======== {q.id} {q.text}")
    problem = None
    try:
        q.fn()
    except CannotAsk as e:
        problem = str(e)
    except Ended:
        raise
    except Exception as e:
        traceback.print_exc()
        problem = repr(e)
    if problem:
        print(f"{q.id:3} NOT ASKED {problem}", flush=True)
    again()
    return problem


def status_of(clean, different, problems):
    if not clean:
        return 3   # run.sh goes on
    return 1 if different else 2 if problems else 0


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--only", default="", help="groups (F, R, L, T) or ids, with commas")
    p.add_argument("--tls", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--long", action="store_true")
    args = p.parse_args()
    only = set(filter(None, args.only.split(",")))
    if unknown := only - {x for q in QUESTIONS for x in (q.id, q.group)}:
        p.error(f"no such question: {' '.join(sorted(unknown))}")
    chosen = [q for q in QUESTIONS
              if (not only or only & {q.id, q.group}) and (args.tls or not q.tls)
              and (args.long or not q.long)]

    def end(signum, frame):
        raise Ended("told to stop: too many requests, out of time, or interrupted")
    signal.signal(signal.SIGTERM, end)
    wire.on_flood = lambda: os.kill(os.getpid(), signal.SIGTERM)
    os.makedirs("/out", exist_ok=True)
    wire.out = open("/out/wire.log", "w")
    problems = []
    try:
        try:
            first_mount()
        except (CannotAsk, OSError) as e:
            raise Ended(f"no NFSv4.0 client here: {e}") from None
        finally:   # the first mount loads the module that has some of it
            for name, value in environment():
                print(f"{name}: {value}", flush=True)
                wire.note(f"{name}: {value}")
        again()
        if any(q.tls for q in chosen):
            tls.make_certificates()
        for q in chosen:
            if problem := ask(q):
                problems.append(f"{q.id}: {problem}")
    except Exception as e:   # the mounts must go before the servers, whatever it was
        if not isinstance(e, Ended):
            traceback.print_exc()
        problems.append(str(e) if isinstance(e, Ended) else repr(e))
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    clean = teardown()
    for d in daemon:
        d.kill()
    report("/out/answers.tsv")
    different = [r for r in rows if not r.good]
    new = [r for r in rows if verdict(r) == "NEW"]
    print(f"\n{len(rows)} checks, {len(different)} different, {len(new)} without a known answer")
    for r in new:
        print(f"{r.id:3} NEW       {r.what}: {r.got!r}")
    for r in different:
        print(f"{r.id:3} DIFFERENT {r.what}: {r.got!r}, expected {r.want!r}")
    for problem in problems:
        print(f"NOT ASKED {problem}")
    sys.stdout.flush()
    return status_of(clean, different, problems)


if __name__ == "__main__":
    sys.exit(main())
