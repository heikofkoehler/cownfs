#!/usr/bin/env python3
"""Write the results of a program as lines "<name> TAB <pass|fail|skip> TAB <message>".

results.py pynfs <file of testserver.py --out> <its output>
results.py tap <directory of the *.t files> <directory of their outputs>
"""
import os
import pickle
import re
import sys


def pynfs(tests, output):
    """One result per test that was selected. Names are the codes of pynfs."""
    # The outcomes of testmod.py. A warning is a wrong answer that pynfs
    # tolerates; it counts as a failure here.
    words = {3: "skip", 4: "fail", 5: "fail", 6: "fail", 7: "pass"}
    unfinished = 0
    for t in tests:
        r = t.result
        if r.outcome == 3 and r.default:
            continue            # not selected
        unfinished += r.outcome not in words
        yield t.code, words.get(r.outcome, "skip"), f"{r}: {r.msg}" if r.msg else str(r)
    if unfinished:
        yield "pynfs:run", "fail", f"{unfinished} tests did not end"
    else:
        yield "pynfs:run", "pass", ""
    # Written after the last test, if its files cannot be removed.
    if "could not clean testdir" in output:
        yield "pynfs:cleanup", "fail", output.split("could not clean testdir", 1)[1][:200]
    else:
        yield "pynfs:cleanup", "pass", ""


def tap(name, text):
    """The results of one test file. Something wrong with the file as a whole
    is a failure called "<file>:run"."""
    problems = re.findall(r"^# run: (.*)$", text, re.M)
    plan = re.search(r"^1\.\.(\d+)", text, re.M)
    seen = {}
    for ok, number, rest in re.findall(r"^(ok|not ok) (\d+)(.*)$", text, re.M):
        if number in seen:
            problems.append(f"number {number} twice")
            continue
        skipped = re.search(r"# *(TODO|SKIP)", rest, re.I)
        seen[number] = "skip" if skipped else "pass" if ok == "ok" else "fail"
        yield f"{name}:{number}", seen[number], rest.strip(" -")
    if not plan:
        problems.append("no plan")
    elif {str(n) for n in range(1, int(plan[1]) + 1)} != set(seen):
        problems.append(f"{plan[1]} tests announced, {len(seen)} seen")
    if problems:
        yield f"{name}:run", "fail", "; ".join(problems)


def tap_files(tests, outputs):
    for d in sorted(os.listdir(tests)):
        if not os.path.isdir(os.path.join(tests, d)):
            continue
        for f in sorted(os.listdir(os.path.join(tests, d))):
            if not f.endswith(".t"):
                continue
            try:
                with open(os.path.join(outputs, f"{d}-{f}"), errors="replace") as fd:
                    text = fd.read()
            except FileNotFoundError:
                text = "# run: not run"
            yield from tap(f"{d}/{f}", text)


def main():
    kind, a, b = sys.argv[1:]
    if kind == "pynfs":
        sys.path[1:1] = ["/pynfs/nfs4.0", "/pynfs/nfs4.0/lib"]
        with open(a, "rb") as fd:
            tests = pickle.load(fd)
        with open(b, errors="replace") as fd:
            results = pynfs(tests, fd.read())
    else:
        results = tap_files(a, b)
    for name, word, message in results:
        print(name, word, " ".join(message.split()), sep="\t")


if __name__ == "__main__":
    main()
