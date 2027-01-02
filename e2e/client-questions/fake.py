#!/usr/bin/env python3
"""A small NFSv4.0 server that answers what it is told to, and writes down
every request. It asks the Linux client questions: see questions.py.

It has no locks, no access checks and no durable state, and it knows one
thread per connection. An absent filesystem is answered as
crates/churnfs-nfs/src/ns_exec.rs does it.

fake.py --rescue [SECONDS] serves an empty tree on all addresses of the
questions, so that mounts whose server has died can be unmounted.
"""
import collections
import os
import socket
import ssl
import struct
import sys
import threading
import time
import traceback

PORT = 2049
# A referral always goes to port 2049, so every server needs an address. The
# unusual net makes a thread that was left in the kernel recognisable.
ADDRESSES = [f"127.7.11.{i}" for i in range(1, 5)]

ERRORS = {
    "OK": 0, "PERM": 1, "NOENT": 2, "IO": 5, "ACCESS": 13, "EXIST": 17, "NOTDIR": 20, "INVAL": 22, "STALE": 70,
    "NOTSUPP": 10004, "DELAY": 10008, "DENIED": 10010, "EXPIRED": 10011, "GRACE": 10013,
    "MOVED": 10019, "STALE_CLIENTID": 10022, "STALE_STATEID": 10023, "BAD_STATEID": 10025,
    "NO_GRACE": 10033, "RECLAIM_BAD": 10034, "RECLAIM_CONFLICT": 10035,
}
NAME_OF_ERROR = {number: name for name, number in ERRORS.items()}
globals().update(ERRORS)

OPS = {
    "ACCESS": 3, "CLOSE": 4, "COMMIT": 5, "CREATE": 6, "GETATTR": 9, "GETFH": 10, "LOCK": 12,
    "LOCKT": 13, "LOCKU": 14, "LOOKUP": 15, "LOOKUPP": 16, "OPEN": 18, "OPEN_CONFIRM": 20,
    "OPEN_DOWNGRADE": 21, "PUTFH": 22, "PUTROOTFH": 24, "READ": 25, "READDIR": 26, "REMOVE": 28,
    "RENAME": 29, "RENEW": 30, "RESTOREFH": 31, "SAVEFH": 32, "SECINFO": 33, "SETATTR": 34,
    "SETCLIENTID": 35, "SETCLIENTID_CONFIRM": 36, "WRITE": 38, "RELEASE_LOCKOWNER": 39,
}
NAME_OF_OP = {number: name for name, number in OPS.items()}

# Attributes of RFC 7530 that are used by number here.
FSID, RDATTR_ERROR, FS_LOCATIONS, MOUNTED_ON_FILEID = 8, 11, 24, 55
ABSENT_ATTRS = {FSID, RDATTR_ERROR, FS_LOCATIONS, MOUNTED_ON_FILEID}


# ---- XDR ----

class R:
    """Reads XDR from a buffer."""

    def __init__(self, buf):
        self.buf, self.pos = buf, 0

    def u32(self):
        self.pos += 4
        return struct.unpack_from(">I", self.buf, self.pos - 4)[0]

    def u64(self):
        self.pos += 8
        return struct.unpack_from(">Q", self.buf, self.pos - 8)[0]

    def fx(self, n):
        """Fixed-length opaque data."""
        if self.pos + n > len(self.buf):
            raise ValueError("the request is too short")
        start = self.pos
        self.pos += n + -n % 4
        return self.buf[start:start + n]

    def op(self):
        """Opaque data with its length."""
        return self.fx(self.u32())


def u32(v):
    return struct.pack(">I", v)


def u64(v):
    return struct.pack(">Q", v)


def opq(b):
    if isinstance(b, str):
        b = b.encode()
    return u32(len(b)) + b + b"\0" * (-len(b) % 4)


def path4(p):
    parts = [x for x in p.split("/") if x]
    return u32(len(parts)) + b"".join(opq(x) for x in parts)


def mask(r):
    """Reads a bitmap4 as a set of numbers."""
    words = [r.u32() for _ in range(r.u32())]
    return {i * 32 + b for i, w in enumerate(words) for b in range(32) if w >> b & 1}


def bitmap(bits):
    words = [0, 0]
    for b in bits:
        words[b // 32] |= 1 << b % 32
    return u32(2) + u32(words[0]) + u32(words[1])


# ---- the tree ----

class Node:
    """A file or directory. `moved` makes it a referral at this entry: None,
    (fl_root, [(host, path)]), or a function of the server that returns one of
    the two."""
    last = 100

    def __init__(self, kind="d", fsid=1, data=b"", fileid=None, mounted_on=None):
        Node.last += 1
        self.kind, self.fsid, self.data = kind, fsid, bytearray(data)
        self.id = fileid or Node.last
        self.mounted_on = mounted_on or self.id
        self.fh = b"FH" + struct.pack(">QQ", fsid, Node.last)
        self.ch, self.parent, self.change, self.moved = {}, None, 1, None

    def add(self, name, node):
        self.ch[name] = node
        node.parent = self
        self.change += 1
        return node

    def find(self, fh):
        if self.fh == fh:
            return self
        for c in list(self.ch.values()):
            if found := c.find(fh):
                return found
        return None


def attrs(node, want, loc=None, rderr=OK, only=None, lease=90):
    """A fattr4 with those of the attributes `want` that the server has."""
    time4 = struct.pack(">QI", 1_700_000_000 + node.change, 0)
    have = {
        1: u32(2 if node.kind == "d" else 1), 2: u32(0), 3: u64(node.change),
        4: u64(len(node.data) if node.kind == "f" else 4096),
        5: u32(1), 6: u32(1), 7: u32(0), FSID: u64(node.fsid) * 2, 9: u32(1), 10: u32(lease),
        RDATTR_ERROR: u32(rderr), 19: opq(node.fh), 20: u64(node.id),
        27: u64(1 << 62), 28: u32(255), 29: u32(255), 30: u64(1 << 20), 31: u64(1 << 20),
        33: u32(0o755 if node.kind == "d" else 0o644), 35: u32(2), 36: opq("0"), 37: opq("0"),
        45: u64(len(node.data)), 47: time4, 52: time4, 53: time4,
        MOUNTED_ON_FILEID: u64(node.mounted_on),
    }
    have[0] = bitmap({0, FS_LOCATIONS, *have})
    if loc:
        root, places = loc
        have[FS_LOCATIONS] = path4(root) + u32(len(places)) + b"".join(
            u32(1) + opq(host) + path4(path) for host, path in places)
    bits = sorted(b for b in want if b in have and (only is None or b in only))
    return bitmap(bits) + opq(b"".join(have[b] for b in bits))


# ---- what was seen ----

Rec = collections.namedtuple("Rec", "t server conn xid kind ops")
Op = collections.namedtuple("Op", "name detail status")


class Wire:
    """Everything that reached a server, in order. kind is connect, close,
    null, tls, compound, or note for a line of the questions themselves.

    A client that repeats a request without a pause must not fill the memory:
    after KEEP records they are only counted, and after FLOOD `on_flood` ends
    the run."""
    KEEP, FLOOD = 20_000, 200_000

    def __init__(self, on_flood=lambda: None, out=None):
        self.start, self.lock = time.time(), threading.Lock()
        self.on_flood, self.out = on_flood, out
        self.recs, self.total = [], 0

    def add(self, server, conn, kind, ops=(), xid=0):
        rec = Rec(time.time() - self.start, server, conn, xid, kind, list(ops))
        with self.lock:
            self.total += 1
            total = self.total
            if total <= self.KEEP:
                self.recs.append(rec)
                if self.out:
                    self.out.write(text(rec) + "\n")
                    self.out.flush()
        if total == self.FLOOD:
            self.on_flood()

    def note(self, line):
        self.add("", 0, "note", [Op(line, "", OK)])

    def mark(self):
        return len(self.recs)

    def since(self, mark=0):
        return self.recs[mark:]

    def count(self, pred, mark=0):
        return sum(1 for rec in self.since(mark) if pred(rec))

    def clear(self):
        with self.lock:
            self.recs, self.total = [], 0


def text(rec):
    ops = " ".join(
        o.name + (f"({o.detail})" if o.detail else "")
        + ("" if o.status == OK else "=NO_REPLY" if o.status is None
           else "=" + NAME_OF_ERROR.get(o.status, str(o.status)))
        for o in rec.ops)
    if rec.kind == "note":
        return f"{rec.t:8.3f} {ops}"
    xid = f" x{rec.xid:08x}" if rec.kind == "compound" else " " + rec.kind.upper()
    return f"{rec.t:8.3f}   {rec.server} c{rec.conn}{xid} {ops}"


def has(rec, name, status=None, detail=None, server=None):
    """Whether a COMPOUND has such an operation."""
    return rec.kind == "compound" and server in (None, rec.server) and any(
        o.name == name and status in (None, o.status) and detail in (None, o.detail)
        for o in rec.ops)


# ---- the server ----

class Ctx:
    """The state of one COMPOUND."""

    def __init__(self, xid, conn):
        self.xid, self.conn = xid, conn
        self.cur, self.absent, self.saved, self.detail = None, None, (None, None), ""
        self.entry = False   # cur is a referral, named by its handle


class Server:
    """An NFSv4.0 server on ip:2049. What can be set while it runs:

    hook          called for every operation with (server, number, R, Ctx).
                  None: no opinion. (status, body): the answer. (None, b""):
                  no reply to the whole request.
    movedfs       fsid -> (fl_root, [(host, path)]): a whole volume that is
                  elsewhere now
    grace         reclaims are allowed, and OPEN by name only with open_in_grace
    badstate      the error for a state ID of another server
    nolocks       the error for the reclaim of a lock, 0 to grant it
    entry_moved   what GETATTR answers for the handle that CREATE gave out for
                  a referral. False: the attributes, as CREATE did. True:
                  MOVED, as for its name
    atomic        `atomic` in the change_info of CREATE
    mk            makes the node for CREATE, from the directory and the name
    tls           None, an ssl.SSLContext, or "cut" to close the connection
                  after the answer to STARTTLS
    """

    boots = 0

    def __init__(self, ip, root, *, wire=None, lease=90, tls=None, port=PORT):
        self.ip, self.root, self.lease, self.tls, self.port = ip, root, lease, tls, port
        self.wire = wire or Wire()
        self.conns, self.last_conn, self.lock = {}, 0, threading.Lock()
        self._new_boot()
        self.state, self.last_id = {}, 1
        self.movedfs, self.hook = {}, None
        self.grace, self.open_in_grace, self.badstate, self.nolocks = False, False, STALE_STATEID, 0
        self.entry_moved = False
        self.atomic, self.mk = 1, lambda cur, name: cur.add(name, Node("d", cur.fsid))
        self.listener = None
        self.start()

    # -- connections

    def start(self):
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.ip, self.port))
        listener.listen(64)
        listener.settimeout(0.2)
        self.port = listener.getsockname()[1]
        self.listener = listener
        self.acceptor = threading.Thread(target=self._accept, args=(listener,), daemon=True)
        self.acceptor.start()

    def stop(self):
        """Closes the listener and every connection."""
        with self.lock:
            listener, self.listener = self.listener, None
            conns, self.conns = self.conns, {}
        if listener:
            self.acceptor.join()   # the address is in use while it waits
            listener.close()
        for c in conns.values():
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            c.close()

    def _new_boot(self):
        """State and client IDs begin with this number, so no two may be equal,
        not even those of an earlier run."""
        Server.boots += 1
        self.boot = (int(time.time()) + Server.boots) & 0xFFFFFFFF

    def restart(self, grace, down=1.0):
        """As a crash and a new process that has lost all state."""
        self.stop()
        time.sleep(down)
        self._new_boot()
        self.state, self.grace = {}, grace
        self.start()
        self.wire.note(f"{self.ip} is back")

    def _accept(self, listener):
        while self.listener is listener:
            try:
                c, peer = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            c.settimeout(None)
            with self.lock:
                if self.listener is not listener:
                    c.close()
                    return
                self.last_conn += 1
                i = self.last_conn
                self.conns[i] = c
            self.wire.add(self.ip, i, "connect", [Op("from port", str(peer[1]), OK)])
            threading.Thread(target=self._serve, args=(c, i), daemon=True).start()

    def _serve(self, c, i):
        try:
            while True:
                length = struct.unpack(">I", self._recv(c, 4))[0] & 0x7FFFFFFF
                reply, starttls = self._rpc(self._recv(c, length), i)
                if reply is not None:
                    c.sendall(u32(len(reply) | 0x80000000) + reply)
                if starttls:
                    c = self._handshake(c, i)
        except (EOFError, OSError):
            pass
        except Exception:
            traceback.print_exc()
        finally:
            c.close()
            with self.lock:
                self.conns.pop(i, None)
            self.wire.add(self.ip, i, "close")

    @staticmethod
    def _recv(c, n):
        buf = bytearray()
        while len(buf) < n:
            part = c.recv(min(n - len(buf), 1 << 20))
            if not part:
                raise EOFError
            buf += part
        return bytes(buf)

    def _handshake(self, c, i):
        if self.tls == "cut":
            raise EOFError
        try:
            c = self.tls.wrap_socket(c, server_side=True)
        except OSError as e:   # ssl.SSLError is one
            self.wire.add(self.ip, i, "tls", [Op("failed", str(e)[:120], OK)])
            raise
        with self.lock:
            if i not in self.conns:   # stopped meanwhile
                raise EOFError
            self.conns[i] = c
        subject = (c.getpeercert() or {}).get("subject", ())
        name = ",".join(v for part in subject for _, v in part)
        self.wire.add(self.ip, i, "tls", [
            Op("version", c.version(), OK), Op("client", name, OK),
            Op("alpn", str(c.selected_alpn_protocol()), OK)])
        return c

    # -- RPC

    def _rpc(self, rec, i):
        """The reply, or None for no reply, and whether TLS starts after it."""
        r = R(rec)
        xid = r.u32()
        r.fx(16)   # CALL, RPC version, program, version
        proc, flavor = r.u32(), r.u32()
        r.op(), r.u32(), r.op()
        ok = u32(xid) + u32(1) + u32(0) + u32(0) + u32(0) + u32(0)
        if proc == 0:
            self.wire.add(self.ip, i, "null", [Op("flavor", str(flavor), OK)], xid)
            if flavor != 7:
                return ok, False
            if self.tls is None:   # MSG_DENIED, AUTH_ERROR, AUTH_TOOWEAK
                return u32(xid) + u32(1) + u32(1) + u32(1) + u32(5), False
            return u32(xid) + u32(1) + u32(0) + u32(0) + opq("STARTTLS") + u32(0), True
        tag = r.op()
        r.u32()   # minor version
        cx, st, results, ops = Ctx(xid, i), OK, [], []
        for _ in range(r.u32()):
            number = r.u32()
            cx.detail = ""
            st, body = self._op(number, r, cx)
            ops.append(Op(NAME_OF_OP.get(number, str(number)), cx.detail, st))
            if st is None:
                break
            results.append(u32(number) + u32(st) + body)
            if st != OK:
                break
        # Before the reply, so that the record is there when the program goes on.
        self.wire.add(self.ip, i, "compound", ops, xid)
        if st is None:
            return None, False
        return ok + u32(st) + opq(tag) + u32(len(results)) + b"".join(results), False

    def _op(self, number, r, cx):
        if self.hook:
            pos = r.pos
            answer = self.hook(self, number, r, cx)
            if answer is not None:
                return answer
            r.pos = pos
        name = NAME_OF_OP.get(number, "")
        do = getattr(self, "op_" + name.lower(), None)
        if do is None:
            return NOTSUPP, b""
        if cx.absent and name not in ("PUTFH", "PUTROOTFH", "GETATTR", "SAVEFH", "RESTOREFH", "RENEW"):
            return MOVED, b""
        answer = do(r, cx)
        return answer if isinstance(answer, tuple) else (answer, b"")

    # -- filehandles

    def absent(self, node):
        """Where the filesystem of `node` is, if it is not here."""
        moved = node.moved(self) if callable(node.moved) else node.moved
        return moved or self.movedfs.get(node.fsid)

    def _at(self, cx, node):
        cx.cur, cx.absent, cx.entry = node, self.absent(node), False
        return OK

    def op_putrootfh(self, r, cx):
        cx.cur, cx.absent = self.root, None
        return OK

    def op_putfh(self, r, cx):
        node = self.root.find(r.op())
        if node is None:
            return STALE
        cx.detail = f"{node.fsid}:{node.id}"
        self._at(cx, node)
        cx.entry = bool(node.moved) and not self.entry_moved
        return OK

    def op_getfh(self, r, cx):
        return OK, opq(cx.cur.fh)

    def op_savefh(self, r, cx):
        cx.saved = cx.cur, cx.absent
        return OK

    def op_restorefh(self, r, cx):
        cx.cur, cx.absent = cx.saved
        return OK

    def op_lookup(self, r, cx):
        name = cx.detail = r.op().decode()
        if name not in cx.cur.ch:
            return NOENT
        return self._at(cx, cx.cur.ch[name])

    def op_lookupp(self, r, cx):
        return self._at(cx, cx.cur.parent) if cx.cur.parent else NOENT

    # -- names and attributes

    def op_access(self, r, cx):
        return OK, u32(r.u32()) * 2   # everything is allowed

    def op_getattr(self, r, cx):
        want = mask(r)
        if not cx.absent or cx.entry:
            return OK, attrs(cx.cur, want, lease=self.lease)
        if not want & {FS_LOCATIONS, RDATTR_ERROR}:
            return MOVED
        cx.detail = "locations"
        return OK, attrs(cx.cur, want, cx.absent, MOVED, ABSENT_ATTRS)

    def op_setattr(self, r, cx):
        r.fx(16)
        bits, values = mask(r), R(r.op())
        cx.detail = ",".join(map(str, sorted(bits)))
        if 4 in bits:   # the size comes first
            size = values.u64()
            cx.cur.data = cx.cur.data[:size].ljust(size, b"\0")
        cx.cur.change += 1
        return OK, bitmap(bits)

    def op_secinfo(self, r, cx):
        r.op()
        cx.cur = None
        return OK, u32(1) + u32(1)

    def _change_info(self, before, cx, atomic=1):
        return u32(atomic) + u64(before) + u64(cx.cur.change)

    def op_create(self, r, cx):
        r.u32()
        name = cx.detail = r.op().decode()
        mask(r), r.op()
        if name in cx.cur.ch:
            return EXIST
        before = cx.cur.change
        made = self.mk(cx.cur, name)
        info = self._change_info(before, cx, self.atomic)
        # The handle and attributes that follow are those of the directory of
        # the parent, also if another node serves it: no MOVED yet. For the
        # requests that come later with this handle see entry_moved.
        cx.cur, cx.absent = made, None
        return OK, info + bitmap(())

    def op_remove(self, r, cx):
        name = cx.detail = r.op().decode()
        if name not in cx.cur.ch:
            return NOENT
        before = cx.cur.change
        del cx.cur.ch[name]
        cx.cur.change += 1
        return OK, self._change_info(before, cx)

    def op_readdir(self, r, cx):
        cookie = r.u64()
        r.fx(8), r.u32(), r.u32()
        want, out = mask(r), b"\0" * 8
        for k, (name, node) in enumerate(list(cx.cur.ch.items()), 3):   # 0 to 2 are reserved
            if k > cookie:
                loc = self.absent(node)
                out += u32(1) + u64(k) + opq(name) + (
                    attrs(node, want, loc, MOVED, ABSENT_ATTRS) if loc
                    else attrs(node, want, lease=self.lease))
        return OK, out + u32(0) + u32(1)

    # -- clients and state

    def _new_state(self, node):
        self.last_id += 1
        other = struct.pack(">III", self.boot, self.last_id, 0)
        self.state[other] = node
        return u32(1) + other

    def _check(self, stateid):
        other = stateid[4:]
        if other in (b"\0" * 12, b"\xff" * 12) or other in self.state:
            return OK
        return BAD_STATEID if other[:4] == u32(self.boot) else self.badstate

    def op_setclientid(self, r, cx):
        r.fx(8)
        cx.detail = r.op().decode(errors="replace")
        r.u32(), r.op(), r.op(), r.u32()
        self.last_id += 1
        return OK, u64(self.boot << 32 | self.last_id) + b"confirm."

    def op_setclientid_confirm(self, r, cx):
        r.fx(16)
        return OK

    def op_renew(self, r, cx):
        boot = r.u64() >> 32
        cx.detail = "own" if boot == self.boot else "other"
        return OK if boot == self.boot else STALE_CLIENTID

    def op_release_lockowner(self, r, cx):
        r.u64(), r.op()
        return OK

    def op_open(self, r, cx):
        r.u32(), r.u32(), r.u32(), r.u64(), r.op()
        create = r.u32()
        if create:
            if r.u32() == 2:   # EXCLUSIVE4
                r.fx(8)
            else:
                mask(r), r.op()
        claim = r.u32()
        before = cx.cur.change
        if claim == 0:
            name = cx.detail = r.op().decode()
            if self.grace and not self.open_in_grace:
                return GRACE
            if name not in cx.cur.ch:
                if not create:
                    return NOENT
                cx.cur.add(name, Node("f", cx.cur.fsid))
            info = self._change_info(before, cx)
            self._at(cx, cx.cur.ch[name])
        elif claim == 1:
            r.u32()
            cx.detail = "reclaim"
            if not self.grace:
                return NO_GRACE
            info = self._change_info(before, cx)
        else:
            return NOTSUPP
        # OPEN4_RESULT_LOCKTYPE_POSIX: without it Linux refuses every lock
        # with ENOLCK. No attributes set, no delegation.
        return OK, self._new_state(cx.cur) + info + u32(4) + bitmap(()) + u32(0)

    def op_close(self, r, cx):
        r.u32()
        stateid = r.fx(16)
        if bad := self._check(stateid):
            return bad
        return OK, stateid

    def op_open_downgrade(self, r, cx):
        stateid = r.fx(16)
        r.fx(12)
        return OK, stateid

    def op_lock(self, r, cx):
        r.u32()
        reclaim = r.u32()
        r.fx(16)
        if r.u32():   # a new lock owner comes with the state ID of the open
            r.u32()
        stateid = r.fx(16)
        cx.detail = "reclaim" if reclaim else ""
        if reclaim and not self.grace:
            return NO_GRACE
        if reclaim and self.nolocks:
            return self.nolocks
        if bad := self._check(stateid):
            return bad
        return OK, self._new_state(cx.cur)

    def op_locku(self, r, cx):
        r.u32(), r.u32()
        stateid = r.fx(16)
        r.fx(16)
        if bad := self._check(stateid):
            return bad
        return OK, stateid

    def op_read(self, r, cx):
        stateid, offset, count = r.fx(16), r.u64(), r.u32()
        cx.detail = f"{offset}+{count}"
        if bad := self._check(stateid):
            return bad
        data = bytes(cx.cur.data[offset:offset + count])
        return OK, u32(offset + count >= len(cx.cur.data)) + opq(data)

    def op_write(self, r, cx):
        stateid, offset, _, data = r.fx(16), r.u64(), r.u32(), r.op()
        cx.detail = f"{offset}+{len(data)}"
        if bad := self._check(stateid):
            return bad
        cx.cur.data = cx.cur.data.ljust(offset, b"\0")
        cx.cur.data[offset:offset + len(data)] = data
        cx.cur.change += 1
        return OK, u32(len(data)) + u32(2) + self._verifier()

    def op_commit(self, r, cx):
        r.fx(12)
        return OK, self._verifier()

    def _verifier(self):
        return u32(self.boot) + u32(0)


def rescue(seconds):
    """Every handle is unknown here, so each request fails at once, and the
    client has a server to take leave of."""
    tls = None
    try:
        from tls import context
        tls = context("nodeA")
    except (ImportError, OSError):
        pass   # no TLS in this run
    wire = Wire()
    servers = []
    for ip in ADDRESSES:
        try:
            servers.append(Server(ip, Node(fsid=9999), wire=wire, tls=tls))
        except OSError as e:
            print(f"rescue: {ip}: {e}", flush=True)
    time.sleep(seconds)
    print(f"rescue: {len(servers)} servers answered {wire.total} times", flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] != ["--rescue"]:
        sys.exit(__doc__)
    rescue(float(sys.argv[2]) if len(sys.argv) > 2 else 15)
