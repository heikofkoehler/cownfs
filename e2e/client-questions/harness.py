"""What the questions have in common: servers, mounts, programs that use them,
checks, and the order in which everything is taken down.

Three rules keep the kernel alive and free of leftovers; other containers may
share it:

- This process serves, so it never opens a path on NFS itself. At its exit the
  kernel would send requests that nobody answers any more. Programs that use a
  mount are children (App, sh).
- A server stops only when no client is connected to it. The client repeats
  calls about its state without an end, also on a soft mount.
- Nothing is unmounted by force while the client repeats a call and has data
  that are not written: Linux 6.8 can crash then (../README.md). So the servers
  first give answers with which it can finish.
"""
import collections
import os
import select
import subprocess
import time

import fake

A, B, C, D = fake.ADDRESSES
OPTIONS = "vers=4.0,proto=tcp,timeo=30,retrans=2"
# Attributes are believed for one second, so a program asks the server again
# after EXPIRE.
FRESH = ",actimeo=1"
EXPIRE = 1.2

Question = collections.namedtuple("Question", "id group text used_by fn long tls",
                                  defaults=(False, False))
Row = collections.namedtuple("Row", "id good what got want")


class CannotAsk(Exception):
    """The question could not be put: nothing is known about the kernel."""


class Ended(Exception):
    """The run was told to stop."""


class OneOf:
    """Several expected answers, where the client is not the same every time."""

    def __init__(self, *answers):
        self.answers = answers

    def __eq__(self, other):
        return other in self.answers

    def __repr__(self):
        return "one of " + ", ".join(map(repr, self.answers))


class Unseen:
    """No answer is known yet, so each one passes. What a kernel said goes into
    docs/plan-items.md, and here in place of this."""

    def __init__(self, guess):
        self.guess = guess

    def __eq__(self, other):
        return True

    def __repr__(self):
        return f"not known, perhaps {self.guess!r}"


class AtMost:
    """An upper limit as the expected answer."""

    def __init__(self, n):
        self.n = n

    def __eq__(self, other):
        return isinstance(other, (int, float)) and other <= self.n

    def __repr__(self):
        return f"at most {self.n}"


wire = fake.Wire()
servers, apps, rows = [], [], []


def serve(ip, root, **options):
    server = fake.Server(ip, root, wire=wire, **options)
    servers.append(server)
    return server


def check(id, what, got, want):
    """Never raises, so that one surprise does not hide the others."""
    row = Row(id, got == want, what, got, want)
    rows.append(row)
    line = f"{id:3} {verdict(row):9} {what}: {got!r}"
    line += "" if verdict(row) == "PASS" else f", expected {want!r}"
    print(line, flush=True)
    wire.note("CHECK " + line)
    return row.good


def verdict(row):
    return "NEW" if isinstance(row.want, Unseen) else "PASS" if row.good else "DIFFERENT"


def wait_for(pred, secs):
    """Limits are generous: they only matter when something is wrong."""
    end = time.monotonic() + secs
    while not pred():
        if time.monotonic() > end:
            return False
        time.sleep(0.05)
    return True


# ---- programs ----

class App:
    """A program that keeps files open: a child that evaluates lines."""
    CODE = """
import errno, fcntl, os, subprocess, sys
def flush():
    for fd in os.listdir("/proc/self/fd"):
        try:
            os.fsync(int(fd))
        except OSError:
            pass
names = dict(os=os, fcntl=fcntl, subprocess=subprocess, flush=flush)
for line in sys.stdin:
    try:
        answer = repr(eval(line, names))
    except OSError as e:
        answer = "ERR " + errno.errorcode.get(e.errno, str(e.errno))
    except Exception as e:   # a name that is missing, since its open failed
        answer = "ERR " + type(e).__name__
    print(answer, flush=True)
"""

    def __init__(self):
        self.p = subprocess.Popen(["python3", "-uc", self.CODE], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True, cwd="/")
        self.asked = self.answer = None
        self.flushed = False
        apps.append(self)

    def hangs(self, timeout=0):
        """Whether the last call has not ended after `timeout`."""
        return (self.asked is not None
                and not select.select([self.p.stdout], [], [], timeout)[0])

    def start(self, expr):
        """False, and nothing is asked, if the call before has not ended."""
        if self.hangs():
            wire.note(f"APP {expr} is not asked: {self.asked} has not ended")
            return False
        if self.asked is not None:
            self.end()   # nobody waited for this answer
        self.asked = expr
        self.p.stdin.write(expr + "\n")
        self.p.stdin.flush()
        return True

    def end(self, timeout=60):
        """The answer to start(), or HANGS; then end() can be called again."""
        if self.asked is None:
            return self.answer
        if self.hangs(timeout):
            answer = "HANGS"
        else:
            answer = self.answer = self.p.stdout.readline().strip() or "ENDED"
        wire.note(f"APP {self.asked} -> {answer}")
        if answer != "HANGS":
            self.asked = None
        return answer

    def do(self, expr, timeout=60):
        """The answer, HANGS, or at once STILL HANGS if an earlier call has not
        ended: a surprise, and the checks after it go on."""
        return self.end(timeout) if self.start(expr) else "STILL HANGS"

    def finished(self):
        """Whether the last call has ended and nothing of its files is unsaved.
        Asks for the latter itself, once."""
        if self.p.poll() is not None:
            return True
        if self.hangs():
            return False
        self.end()
        if self.flushed:
            return True
        self.flushed = True
        try:
            self.start("flush()")
        except OSError:   # it ends just now
            return True
        return False

    def open(self, name, path):
        """Opens `path` as the variable `name`."""
        return self.do(f"globals().update({name}=os.open({path!r}, os.O_RDWR))")


class Place:
    """A mount namespace of its own with `source` at `at`, as a container has."""

    def __init__(self, propagation, source, at):
        os.makedirs(at, exist_ok=True)
        self.p = subprocess.Popen(
            ["unshare", "-m", "--propagation", propagation, "bash", "-c",
             'mount --bind "$0" "$1" && echo ready && exec sleep 100000', source, at],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True, cwd="/")
        apps.append(self)
        self.finished = lambda: True
        self.ready = self.p.stdout.readline().strip() == "ready"

    def sh(self, command, *wrap):
        return sh(["nsenter", "-t", str(self.p.pid), "-m", "--", *wrap, "bash", "-c", command])


def sh(command, timeout=60):
    """Runs a command line, or a list of arguments. Returns what
    subprocess.run does; the status 124 or 137 says that it was ended."""
    args = ["bash", "-c", command] if isinstance(command, str) else command
    wire.note("$ " + (command if isinstance(command, str) else " ".join(command)))
    done = subprocess.run(["timeout", "-k", "5", str(timeout), *args], capture_output=True,
                          text=True, cwd="/", stdin=subprocess.DEVNULL)
    for line in (done.stdout + done.stderr).splitlines()[:40]:
        wire.note("  | " + line)
    wire.note(f"  status {done.returncode}")
    return done


# ---- mounts ----

def mounts(under="/"):
    """Where NFS is mounted, from the kernel's list: no path is touched."""
    found = []
    with open("/proc/self/mountinfo") as f:
        for line in f:
            left, _, right = line.partition(" - ")
            if right.startswith("nfs"):
                at = left.split()[4]
                if at.startswith(under):
                    found.append(at)
    return found


def mount(src, at="/m", extra="", hard=False):
    """Returns (status, what mount said). hard only where the question is about
    hard mounts, and only with a server that comes back."""
    os.makedirs(at, exist_ok=True)
    options = f"{OPTIONS},{'hard' if hard else 'soft'}{extra}"
    done = sh(f"mount -t nfs -o {options} {src} {at}", 120)
    return done.returncode, done.stderr.strip()


def must_mount(src, at="/m", extra="", hard=False):
    status, said = mount(src, at, extra, hard)
    if status:
        raise CannotAsk(f"mount of {src} failed: {said}")


def umount(at, flag="-f"):
    """-f also ends the requests that are under way, if the mount is busy."""
    return subprocess.run(["timeout", "-k", "5", "30", "umount", flag, at],
                          capture_output=True).returncode == 0


def calm():
    """Answers with which the client comes to an end, whatever was asked."""
    for s in servers:
        s.hook, s.grace, s.nolocks, s.badstate = None, False, 0, fake.EXPIRED
        if s.listener is None:   # the question ended before it came back
            s.start()


def teardown(mounted=mounts, umount=umount, finish=60, patience=20, limit=60):
    """What is under way, programs, mounts, connections, servers, in this
    order. False, with the servers still up, if something stays. `finish` is
    long because the client repeats a call only every 15 s in the end."""
    calm()
    if not wait_for(lambda: all([a.finished() for a in apps]), finish):
        print("a program does not end: the mounts are taken from it", flush=True)
    for a in apps:
        a.p.kill()

    def ended():
        return all(a.p.poll() is not None for a in apps)

    def unmounted():
        # Again and again: a killed program still closes its files, and that
        # request can hang like the one before it.
        for at in sorted(mounted(), key=len, reverse=True):
            umount(at)
        return ended() and not mounted()
    if not wait_for(unmounted, patience):
        print("a mount is busy: it is detached", flush=True)
        for at in sorted(mounted(), key=len, reverse=True):
            umount(at, "-l")
    if not wait_for(lambda: ended() and not any(s.conns for s in servers), limit) or mounted():
        return False
    apps.clear()
    for s in servers:
        s.stop()
    servers.clear()
    return True


# ---- the report ----

def kernel():
    """(6, 8) for 6.8.0-117-generic."""
    return tuple(int(n) for n in os.uname().release.split(".")[:2])


def environment():
    """What the answers depend on."""
    def first(path):
        try:
            with open(path) as f:
                return f.readline().strip()
        except OSError:
            return "?"

    u = os.uname()
    packages = ("nfs-common", "coreutils", "findutils", "rsync", "ktls-utils")
    versions = subprocess.run(["dpkg-query", "-W", "-f", "${Package} ${Version}, ", *packages],
                              capture_output=True, text=True).stdout.rstrip(", ")
    with open("/etc/os-release") as f:
        system = dict(line.rstrip().split("=", 1) for line in f if "=" in line)
    return [
        ("kernel", f"{u.release} {u.machine}"),
        ("programs", f"{system['PRETTY_NAME'].strip(chr(34))}: {versions}"),
        ("nfs_mountpoint_timeout", first("/proc/sys/fs/nfs/nfs_mountpoint_timeout") + " s"),
        ("mount options", OPTIONS + ",soft"),
    ]


def report(path):
    """The results as lines with tabs, with the environment before them."""
    with open(path, "w") as f:
        for name, value in environment():
            f.write(f"# {name}\t{value}\n")
        for r in rows:
            f.write(f"{r.id}\t{verdict(r)}\t{r.what}\t{r.got!r}\t{r.want!r}\n")
