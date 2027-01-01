#!/usr/bin/env python3
"""Tests of compare.py and results.py, and of the form of the two lists.
Needs no container: python3 e2e/conformance/compare_test.py"""
import os
import re
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import compare as c
import results as r

GOOD = """# at least 2
A1 both 4.1 reason
B1 image V2.3 reason
C1 object - reason
chown/00.t:2-4,7 both open reason
"""


def differences(text, server, **words):
    """What compare.py finds; results are pass unless given, _ is for names."""
    lines, least, errors = c.read_list(text)
    base = {n: "fail" for line in lines if line.on(server) and not line.unstable for n in line.names}
    base.update({"P1": "pass", "P2": "pass"})
    base.update(words.pop("also", {}))
    base.update(words)
    found = {n: (w, "") for n, w in base.items() if w is not None}
    wrong, notes = c.compare(lines, least, found, server)
    return errors + wrong, notes


class Rules(unittest.TestCase):
    def test_what_is_expected_is_good(self):
        for server in ("image", "object"):
            self.assertEqual(differences(GOOD, server), ([], []))

    def test_1_a_failure_that_is_not_listed(self):
        wrong, _ = differences(GOOD, "image", P1="fail")
        self.assertEqual(wrong, ["failed, not listed: P1  "])

    def test_1_a_failure_listed_for_the_other_server(self):
        self.assertIn("failed, not listed: C1  ", differences(GOOD, "image", C1="fail")[0])
        self.assertIn("failed, not listed: B1  ", differences(GOOD, "object", B1="fail")[0])

    def test_2_a_listed_test_that_passes(self):
        self.assertEqual(differences(GOOD, "image", A1="pass")[0], ["listed, but passes: A1  (item 4.1)"])
        # In the middle of a range.
        wrong, _ = differences(GOOD, "image", also={"chown/00.t:3": "pass"})
        self.assertEqual(wrong, ["listed, but passes: chown/00.t:3  (item open)"])
        # Listed for the other server only: nothing to say.
        self.assertEqual(differences(GOOD, "image", C1="pass")[0], [])

    def test_3_a_listed_test_that_does_not_run(self):
        self.assertEqual(differences(GOOD, "image", A1=None)[0], ["listed, but did not run: A1"])
        self.assertEqual(differences(GOOD, "image", A1="skip")[0], ["listed, but skipped: A1  "])

    def test_a_skipped_test_that_is_not_listed_is_no_difference(self):
        self.assertEqual(differences(GOOD, "image", S1="skip")[0], [])

    def test_4_too_few_tests(self):
        few = "# at least 3\n"
        self.assertEqual(differences(few, "image")[0], ["only 2 tests ran, at least 3 should"])
        self.assertEqual(differences(few, "image", S1="skip")[0], ["only 2 tests ran, at least 3 should"])
        self.assertEqual(differences(few, "image", P3="pass")[0], [])

    def test_4_no_results_at_all(self):
        lines, least, errors = c.read_list("# at least 1\n")
        self.assertEqual(c.read_results(""), ({}, []))
        self.assertTrue(c.compare(lines, least, {}, "image")[0])
        # Without a minimum the list is wrong, so this cannot be forgotten.
        self.assertTrue(c.read_list("")[2])

    def test_5_lines_that_say_too_little(self):
        for line in ("A1", "A1 both", "A1 both 4.1", "A1 both reason only", "A1 all 4.1 reason",
                     "A1 both 4.1 TODO look", "A1 both 4.1 TODO", "a.t:5-4 both 4.1 reason"):
            self.assertEqual(len(c.read_list("# at least 1\n" + line)[2]), 1, line)

    def test_5_names_listed_twice(self):
        for a, b, n in (("A1 both", "A1 both", 2), ("A1 both", "A1 image", 1), ("A1 image", "A1 object", 0),
                        ("a.t:1-3 both", "a.t:3 object", 1), ("a.t:1-3 both", "a.t:4 both", 0), ("a.t:1-3,5 both", "a.t:4-6 both", 2)):
            errors = c.read_list(f"# at least 1\n{a} 4.1 x\n{b} 4.1 x\n")[2]
            self.assertEqual(len(errors), n, (a, b))
        errors = c.read_list("# at least 1\nA1 both 4.1 x\n# unstable\nA1 both 4.1 x\n")[2]
        self.assertEqual(len(errors), 2)

    def test_unstable_tests_are_reported_and_decide_nothing(self):
        text = GOOD + "# unstable\nU1 both 4.4 depends on the time\n"
        for word in ("pass", "fail", "skip"):
            wrong, notes = differences(text, "image", U1=word)
            self.assertEqual((wrong, notes), ([], [f"unstable: U1: {word}"]))
        self.assertEqual(differences(text, "image"), ([], []))
        self.assertEqual(len(c.read_list(GOOD + "# unstable\nU1 both 4.4\n")[2]), 1)

    def test_damaged_results(self):
        self.assertEqual(len(c.read_results("A1\tpass\t\nA1\tfail\t\n")[1]), 1)
        self.assertEqual(len(c.read_results("A1 pass\n")[1]), 1)

    def test_update(self):
        results = {"A1": ("pass", ""), "B1": ("fail", ""), "chown/00.t:2": ("fail", ""),
                   "chown/00.t:3": ("pass", ""), "chown/00.t:4": ("fail", ""), "chown/00.t:7": ("fail", ""),
                   "N1": ("fail", "wrong"), "x/1.t:1": ("fail", "m"), "x/1.t:2": ("fail", "n")}
        text = c.update(GOOD, results, "image")
        self.assertEqual(text.splitlines(), [
            "# at least 2",
            "A1 object 4.1 reason",
            "B1 image V2.3 reason",
            "C1 object - reason",
            "chown/00.t:2,4,7 both open reason",
            "chown/00.t:3 object open reason",
            "N1 image - TODO wrong",
            "x/1.t:1-2 image - TODO m",
        ])
        lines, least, errors = c.read_list(text)
        self.assertEqual(c.compare(lines, least, results, "image")[0], [])
        self.assertEqual(errors, ["line 7, N1: no reason", "line 8, x/1.t:1-2: no reason"])

    def test_names(self):
        self.assertEqual(c.names("a/0.t:2,5-7"), ["a/0.t:2", "a/0.t:5", "a/0.t:6", "a/0.t:7"])
        self.assertEqual(c.names("LOOK2r"), ["LOOK2r"])
        many = [f"a/0.t:{n}" for n in range(500) if n % 3] + ["b/1.t:1", "X"]
        joined = c.join(many)
        self.assertEqual([n for j in joined for n in c.names(j)], many)
        self.assertGreater(len(joined), 3)
        self.assertLess(max(map(len, joined)), 100)


class Tap(unittest.TestCase):
    def results(self, text):
        return {n: w for n, w, _ in r.tap("a/0.t", text)}

    def test_words(self):
        self.assertEqual(self.results("1..4\nok 1\nnot ok 2 - tried 'x', expected 0, got EIO\n"
                                      "not ok 3 # TODO later\nok 4 # SKIP no\n"),
                         {"a/0.t:1": "pass", "a/0.t:2": "fail", "a/0.t:3": "skip", "a/0.t:4": "skip"})

    def test_files_that_did_not_end_well(self):
        for text in ("1..2\nok 1\n", "1..1\nok 1\nok 2\n", "ok 1\n", "", "1..1\nok 1\nok 1\n",
                     "1..1\nok 1\n# run: status 124 after 300 s\n"):
            self.assertEqual(self.results(text).get("a/0.t:run"), "fail", text)


class Pynfs(unittest.TestCase):
    def results(self, *outcomes, output=""):
        tests = [types.SimpleNamespace(code=f"T{n}", result=types.SimpleNamespace(outcome=o, msg="", default=d))
                 for n, (o, d) in enumerate(outcomes)]
        return {n: w for n, w, _ in r.pynfs(tests, output)}

    def test_words(self):
        # Omitted for a dependency, failure, unsupported, warning, pass, not selected.
        found = self.results((3, False), (4, False), (5, False), (6, False), (7, True), (3, True))
        self.assertEqual(found, {"T0": "skip", "T1": "fail", "T2": "fail", "T3": "fail", "T4": "pass",
                                 "pynfs:run": "pass", "pynfs:cleanup": "pass"})

    def test_a_run_that_was_stopped(self):
        self.assertEqual(self.results((7, True), (1, True), (0, False))["pynfs:run"], "fail")

    def test_files_that_cannot_be_removed(self):
        found = self.results((7, True), output="WARNING: could not clean testdir due to:\nx")
        self.assertEqual(found["pynfs:cleanup"], "fail")


class Lists(unittest.TestCase):
    """The lists in this directory."""

    def test_form_and_items(self):
        with open(os.path.join(HERE, "../../docs/plan.md")) as fd:
            items = set(re.findall(r"\bV?\d+\.\d+\b", fd.read()))
        for name in ("pynfs", "pjdfstest"):
            with open(os.path.join(HERE, name + "-expected.txt")) as fd:
                lines, _, errors = c.read_list(fd.read())
            self.assertEqual(errors, [], name)
            for line in lines:
                self.assertIn(line.item, items | {"-", "open"}, line.name)


if __name__ == "__main__":
    unittest.main()
