#!/usr/bin/env python3
"""Tests of the fake server and of the order of the teardown, without a kernel
client, without root, in a few seconds:
python3 e2e/client-questions/fake_test.py"""
import os
import socket
import struct
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import fake
import harness
import questions
from fake import (ERRORS, FSID, FS_LOCATIONS, GRACE, MOUNTED_ON_FILEID, MOVED, NO_GRACE, OK, OPS,
                  RDATTR_ERROR, STALE, Node, R, bitmap, mask, opq, path4, u32, u64)


def words(*numbers):
    return struct.pack(f">{len(numbers)}I", *numbers)


def call(ops, xid=7):
    """A COMPOUND with the operations [(name, body)], in a record."""
    body = words(xid, 0, 2, 100003, 4, 1, 1, 0, 0, 0) + opq("tag") + words(0, len(ops))
    body += b"".join(u32(OPS[name]) + args for name, args in ops)
    return u32(len(body) | 0x80000000) + body


def null(flavor, xid=7):
    body = words(xid, 0, 2, 100003, 4, 0, flavor, 0, 0, 0)
    return u32(len(body) | 0x80000000) + body


def by_name(name, create=False):
    """The arguments of OPEN for a file, by name."""
    how = words(1, 0) + bitmap(()) + opq(b"") if create else u32(0)
    return words(0, 3, 0) + u64(1) + opq("owner") + how + u32(0) + opq(name)


def reclaim():
    return words(0, 3, 0) + u64(1) + opq("owner") + u32(0) + words(1, 0)


class Connection:
    def __init__(self, server):
        self.s = socket.create_connection((server.ip, server.port), 10)

    def send(self, record):
        self.s.sendall(record)

    def record(self):
        """The next reply, or None if the server closes."""
        def read(n):
            buf = b""
            while len(buf) < n:
                part = self.s.recv(n - len(buf))
                if not part:
                    return None
                buf += part
            return buf
        head = read(4)
        return head and read(struct.unpack(">I", head)[0] & 0x7FFFFFFF)

    def compound(self, *ops):
        """The status of the last operation, how many were answered, and a
        reader that stands behind the header of the last one."""
        self.send(call(ops))
        r = R(self.record())
        assert [r.u32() for _ in range(6)] == [7, 1, 0, 0, 0, 0]
        status = r.u32()
        r.op()
        return status, r.u32(), r


class Case(unittest.TestCase):
    def server(self, root, **options):
        s = fake.Server("127.0.0.1", root, port=0, **options)
        self.addCleanup(s.stop)
        return s

    def connect(self, server):
        c = Connection(server)
        self.addCleanup(c.s.close)
        return c


class Xdr(unittest.TestCase):
    def test_numbers(self):
        self.assertEqual(u32(0x01020304), b"\1\2\3\4")
        self.assertEqual(u64(0x0102030405060708), b"\1\2\3\4\5\6\7\x08")
        r = R(u32(5) + u64(1 << 40))
        self.assertEqual((r.u32(), r.u64()), (5, 1 << 40))

    def test_opaque_is_padded(self):
        for n, size in ((0, 4), (1, 8), (3, 8), (4, 8), (5, 12)):
            b = opq(b"x" * n)
            self.assertEqual(len(b), size)
            r = R(b + u32(9))
            self.assertEqual((r.op(), r.u32()), (b"x" * n, 9))
        with self.assertRaises(ValueError):
            R(u32(8) + b"1234").op()

    def test_path(self):
        self.assertEqual(path4("/"), bytes(4))
        self.assertEqual(path4("/.volumes/U1"),
                         bytes.fromhex("00000002 00000008 2e766f6c756d6573 00000002 55310000"))

    def test_bitmap(self):
        self.assertEqual(bitmap({0, 33}), words(2, 1, 2))
        self.assertEqual(mask(R(words(3, 1 << 8, 1 << 23, 1))), {8, 55, 64})


# 127.7.11.2:/.volumes/U1 at the root "/": fs_root with no component, one
# location with one server and two components (RFC 7530, 5.8.2.12 and 8.4;
# RFC 7531, fs_locations4).
LOCATION = bytes.fromhex(
    "00000000 00000001"
    "00000001 0000000a 3132372e372e31312e32 0000"
    "00000002 00000008 2e766f6c756d6573 00000002 55310000")


class Replies(Case):
    def world(self):
        root = Node(fsid=9)
        root.add("f", Node("f", 9, b"0123456789", fileid=0x22))
        x = root.add("x", Node(fsid=5, mounted_on=7))
        x.moved = ("/", [("127.7.11.2", "/.volumes/U1")])
        return root

    def test_the_bytes_of_a_lookup(self):
        root = self.world()
        root.fh = b"ROOT"
        root.ch["f"].fh = b"HANDLE"
        c = self.connect(self.server(root))
        c.send(call([("PUTFH", opq(b"ROOT")), ("LOOKUP", opq("f")), ("GETFH", b""),
                     ("GETATTR", bitmap({1, 4, 20}))], xid=0x1234))
        self.assertEqual(c.record(), bytes.fromhex(
            "00001234 00000001 00000000 00000000 00000000 00000000"   # accepted, AUTH_NONE
            "00000000 00000003 74616700 00000004"                     # NFS4_OK, tag, 4 results
            "00000016 00000000"                                       # PUTFH
            "0000000f 00000000"                                       # LOOKUP
            "0000000a 00000000 00000006 48414e444c45 0000"            # GETFH
            "00000009 00000000 00000002 00100012 00000000 00000014"   # GETATTR: 1, 4, 20
            "00000001 000000000000000a 0000000000000022"))            # NF4REG, size, fileid

    def test_a_referral(self):
        c = self.connect(self.server(self.world()))
        at = ("PUTROOTFH", b""), ("LOOKUP", opq("x"))
        self.assertEqual(c.compound(*at)[:2], (OK, 2))
        self.assertEqual(c.compound(*at, ("GETFH", b""))[:2], (MOVED, 3))
        self.assertEqual(c.compound(*at, ("GETATTR", bitmap({1, 8, 55})))[:2], (MOVED, 3))
        status, _, r = c.compound(*at, ("GETATTR", bitmap({1, 3, 8, 11, 20, 24, 55})))
        self.assertEqual(status, OK)
        r.fx(3 * 8)
        self.assertEqual(mask(r), {FSID, RDATTR_ERROR, FS_LOCATIONS, MOUNTED_ON_FILEID})
        self.assertEqual(r.op(), u64(5) * 2 + u32(MOVED) + LOCATION + u64(7))

    def test_readdir_goes_on_past_a_referral(self):
        c = self.connect(self.server(self.world()))
        status, _, r = c.compound(("PUTROOTFH", b""), ("READDIR", u64(0) + bytes(8)
                                                       + words(999, 999) + bitmap({FSID})))
        self.assertEqual(status, OK)
        r.fx(2 * 8 + 8)
        names = []
        while r.u32():
            r.u64()
            names.append(r.op())
            mask(r), r.op()
        self.assertEqual((names, r.u32()), ([b"f", b"x"], 1))

    def test_create_answers_for_a_fork_elsewhere(self):
        root = self.world()
        s = self.server(root)
        s.movedfs[6] = ("/", [("127.7.11.2", "/y")])
        s.mk = lambda cur, name: cur.add(name, Node(fsid=6))
        c = self.connect(s)
        create = "CREATE", u32(2) + opq("y") + bitmap(()) + opq(b"")
        self.assertEqual(c.compound(("PUTROOTFH", b""), create, ("GETFH", b""),
                                    ("GETATTR", bitmap({8})))[:2], (OK, 4))
        self.assertEqual(c.compound(("PUTROOTFH", b""), ("LOOKUP", opq("y")), ("GETFH", b""))[0],
                         MOVED)
        self.assertEqual(c.compound(("PUTROOTFH", b""), create)[0], ERRORS["EXIST"])

    def test_the_handle_of_create_is_no_referral(self):
        s = self.server(self.world())
        c = self.connect(s)

        def make(cur, name):
            made = cur.add(name, Node(fsid=6, mounted_on=70))
            made.moved = ("/", [("127.7.11.2", "/y")])
            return made
        s.mk = make
        create = "CREATE", u32(2) + opq("y") + bitmap(()) + opq(b"")
        status, _, r = c.compound(("PUTROOTFH", b""), create, ("GETFH", b""))
        self.assertEqual(status, OK)
        r.fx(3 * 8 + 20 + 12)   # three headers, change_info, no attributes set
        at = "PUTFH", opq(r.op())
        get = "GETATTR", bitmap({FSID, MOUNTED_ON_FILEID})
        by_name = ("PUTROOTFH", b""), ("LOOKUP", opq("y"))
        for moved, want in ((False, OK), (True, MOVED)):
            s.entry_moved = moved
            self.assertEqual(c.compound(at, get)[0], want)
            # Everything else is at the other node, and so is the name.
            self.assertEqual(c.compound(at, ("LOOKUP", opq("z")))[0], MOVED)
            self.assertEqual(c.compound(*by_name, get)[0], MOVED)
            self.assertEqual(c.compound(at, *by_name, get)[0], MOVED)
        s.entry_moved = False
        _, _, r = c.compound(at, get)
        r.fx(2 * 8 + 3 * 4)   # two headers, the bitmap
        self.assertEqual(r.op(), u64(6) * 2 + u64(70))
        del s.root.ch["y"]
        self.assertEqual(c.compound(at, get)[0], STALE)

    def test_open_says_that_locks_work(self):
        c = self.connect(self.server(self.world()))
        status, _, r = c.compound(("PUTROOTFH", b""), ("OPEN", by_name("f")))
        self.assertEqual(status, OK)
        r.fx(2 * 8 + 16 + 20)   # two headers, the state ID, change_info
        self.assertEqual(r.u32(), 4)   # OPEN4_RESULT_LOCKTYPE_POSIX

    def test_grace(self):
        s = self.server(self.world())
        c = self.connect(s)
        f = opq(s.root.ch["f"].fh)
        open_f, again = (("PUTROOTFH", b""), ("OPEN", by_name("f"))), \
            (("PUTFH", f), ("OPEN", reclaim()))
        self.assertEqual((c.compound(*open_f)[0], c.compound(*again)[0]), (OK, NO_GRACE))
        s.grace = True
        self.assertEqual((c.compound(*open_f)[0], c.compound(*again)[0]), (GRACE, OK))
        s.open_in_grace = True
        self.assertEqual(c.compound(*open_f)[0], OK)

    def test_the_error_for_a_strange_state_id(self):
        s = self.server(self.world())
        c = self.connect(s)
        f = opq(s.root.ch["f"].fh)

        def read(other):
            return c.compound(("PUTFH", f), ("READ", u32(1) + other + u64(0) + u32(5)))[0]
        self.assertEqual(read(bytes(12)), OK)
        self.assertEqual(read(u32(s.boot) + bytes(8)), ERRORS["BAD_STATEID"])
        for name in ("STALE_STATEID", "EXPIRED"):
            s.badstate = ERRORS[name]
            self.assertEqual(read(u32(s.boot + 1) + bytes(8)), ERRORS[name])

    def test_hook(self):
        s = self.server(self.world())
        c = self.connect(s)
        seen = []

        def hook(server, op, r, cx):
            if op == OPS["LOOKUP"]:
                seen.append(r.op())
                return answer
        s.hook = hook
        at = ("PUTROOTFH", b""), ("LOOKUP", opq("f"))
        answer = None   # no opinion, and what it has read is read again
        self.assertEqual((c.compound(*at)[0], seen), (OK, [b"f"]))
        answer = ERRORS["DELAY"], b""
        self.assertEqual(c.compound(*at)[0], ERRORS["DELAY"])
        answer = None, b""   # no reply, and the connection stays
        c.send(call(at))
        harness.wait_for(lambda: s.wire.recs[-1].ops[-1].status is None, 10)
        s.hook = None
        self.assertEqual(c.compound(*at)[0], OK)

    def test_a_restart_forgets_state_and_keeps_files(self):
        s = self.server(self.world())
        c = self.connect(s)
        c.compound(("PUTROOTFH", b""), ("OPEN", by_name("new", create=True)))
        self.assertEqual(len(s.state), 1)
        s.restart(grace=True, down=0)
        self.assertIsNone(c.record())
        self.assertEqual((s.state, "new" in s.root.ch), ({}, True))
        self.assertEqual(self.connect(s).compound(("PUTROOTFH", b""), ("LOOKUP", opq("new")))[0],
                         OK)


class Tls(Case):
    def test_starttls(self):
        s = self.server(Node(), tls="cut")
        c = self.connect(s)
        c.send(null(0))
        self.assertEqual(c.record(), words(7, 1, 0, 0, 0, 0))
        c.send(null(7))
        # RFC 9289: accepted, and a verifier of AUTH_NONE that says STARTTLS.
        self.assertEqual(c.record(), words(7, 1, 0, 0, 8) + b"STARTTLS" + u32(0))
        self.assertIsNone(c.record())

    def test_a_server_without_tls_refuses(self):
        c = self.connect(self.server(Node()))
        c.send(null(7))
        self.assertEqual(c.record(), words(7, 1, 1, 1, 5))   # denied, AUTH_ERROR, AUTH_TOOWEAK


class Flood(unittest.TestCase):
    def test_a_client_that_never_stops(self):
        ended = []
        w = fake.Wire(on_flood=lambda: ended.append(w.total))
        for _ in range(w.KEEP + 1):
            w.add("ip", 1, "null")
        self.assertEqual((len(w.recs), w.total, ended), (w.KEEP, w.KEEP + 1, []))
        for _ in range(w.FLOOD):
            w.add("ip", 1, "null")
        self.assertEqual((len(w.recs), ended), (w.KEEP, [w.FLOOD]))


class Programs(unittest.TestCase):
    """What a program that never answers does to a question."""
    NEVER = "os.read(os.pipe()[0], 1)"

    def setUp(self):
        for patch in (mock.patch.object(questions, "teardown", self.teardown),
                      mock.patch("builtins.print")):
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(harness.rows.clear)

    @staticmethod
    def teardown():
        programs = [a.p for a in harness.apps]
        done = harness.teardown(lambda: [], None, finish=0.2)
        for p in programs:
            p.stdin.close(), p.stdout.close()
        return done

    def ask(self, fn):
        harness.rows.clear()
        problem = questions.ask(questions.Question("X1", "X", "?", "-", fn))
        return problem, [(r.got, r.good) for r in harness.rows]

    def test_a_hang_does_not_hide_the_checks_after_it(self):
        def fn():
            app = harness.App()
            harness.check("X1", "first", app.do(self.NEVER, 0.2), "b''")
            harness.check("X1", "second", app.do("1 + 1"), "2")
            harness.check("X1", "another program", harness.App().do("1 + 1"), "2")
        self.assertEqual(self.ask(fn), (None, [("HANGS", False), ("STILL HANGS", False),
                                               ("2", True)]))
        self.assertEqual(harness.apps, [])

    def test_an_answer_that_comes_late(self):
        app = harness.App()
        app.start("1 + 1")
        self.assertTrue(harness.wait_for(lambda: not app.hangs(), 60))
        self.assertEqual(app.do("3 + 3"), "6")   # not the 2 that nobody fetched
        self.assertEqual(app.end(0), "6")
        self.assertTrue(self.teardown())

    def test_an_open_that_failed_does_not_end_the_program(self):
        app = harness.App()
        self.assertEqual(app.open("f", "/no/such/file"), "ERR ENOENT")
        self.assertEqual(app.do("os.fsync(f)"), "ERR NameError")
        self.assertEqual(app.do("1 + 1"), "2")
        self.assertTrue(self.teardown())

    def test_a_question_that_stops_early(self):
        def fn():
            harness.check("X1", "first", 1, 2)
            raise harness.CannotAsk("no mount")
        self.assertEqual(self.ask(fn), ("no mount", [(1, False)]))

    def test_the_exit_status(self):
        status = questions.status_of
        self.assertEqual([status(True, [], []), status(True, [1], []), status(True, [], ["x"]),
                          status(True, [1], ["x"]), status(False, [1], [])], [0, 1, 2, 1, 3])

    def test_an_answer_that_nobody_knows_yet(self):
        harness.rows.clear()
        self.assertTrue(harness.check("X1", "new", 5, harness.Unseen(6)))
        self.assertEqual(harness.verdict(harness.rows[0]), "NEW")


class Teardown(unittest.TestCase):
    """harness.teardown with a list of mounts that is not the kernel's."""

    class Stub:
        """A server that makes the client hang, and a program that waits for it."""

        def __init__(self, log, ends=True):
            self.log, self.conns, self.p, self.alive = log, {1: None}, self, True
            self.hook, self.grace, self.nolocks, self.badstate = print, True, 1, fake.STALE_STATEID
            self.listener, self.ends, self.asked = None, ends, 0

        def start(self):
            self.log.append("start")
            self.listener = self

        def finished(self):
            """At the third look, if the servers let it."""
            self.asked += 1
            s = harness.servers[0]
            calm = (s.hook, s.grace, s.nolocks, s.badstate) == (None, False, 0, fake.EXPIRED)
            if self.asked == 1:
                self.log.append("calm" if calm else "not calm")
            if self.asked == 3 and self.ends:
                self.log.append("finished")
            return self.ends and self.asked >= 3

        def kill(self):
            self.log.append("kill")

        def poll(self):
            return None if self.alive else 0

        def stop(self):
            self.log.append("stop with connections" if self.conns else "stop")

    def run_it(self, busy=0, stays=False, ends=True):
        """busy: how many times umount -f fails before the program lets go."""
        log = []
        server, app = self.Stub(log), self.Stub(log, ends)
        mounted = ["/m", "/m/fork", "/m/fork/inner"]
        harness.servers[:], harness.apps[:] = [server], [app]
        self.addCleanup(harness.servers.clear)
        self.addCleanup(harness.apps.clear)
        left = [busy]

        def let_go():
            app.alive = False
            if not stays:
                server.conns = {}

        def umount(at, flag="-f"):
            log.append(f"{flag} {at}")
            if at == "/m" and flag == "-f" and left[0]:
                left[0] -= 1
                return
            mounted.remove(at)
            if not mounted:
                let_go()
        with mock.patch("builtins.print"):
            return harness.teardown(lambda: list(mounted), umount, 10 if ends else 0.2,
                                    0.2, 0.2), log

    BEFORE = ["start", "calm", "finished", "kill"]

    def test_order(self):
        """First the servers let the client go, and what is under way ends. A
        forced unmount before that has crashed a kernel."""
        self.assertEqual(self.run_it(), (True, [
            *self.BEFORE, "-f /m/fork/inner", "-f /m/fork", "-f /m", "stop"]))
        self.assertEqual(harness.servers, [])

    def test_a_program_that_never_ends(self):
        done, log = self.run_it(ends=False)
        self.assertEqual((done, log[:3], log[-1]), (True, ["start", "calm", "kill"], "stop"))

    def test_a_busy_mount_is_tried_again(self):
        self.assertEqual(self.run_it(busy=1), (True, [
            *self.BEFORE, "-f /m/fork/inner", "-f /m/fork", "-f /m", "-f /m", "stop"]))

    def test_the_last_resort(self):
        done, log = self.run_it(busy=1000)
        self.assertEqual((done, log[-2:]), (True, ["-l /m", "stop"]))

    def test_no_server_stops_while_a_client_is_connected(self):
        done, log = self.run_it(stays=True)
        self.assertEqual((done, log[-1]), (False, "-f /m"))
        self.assertEqual(len(harness.servers), 1)


if __name__ == "__main__":
    unittest.main()
