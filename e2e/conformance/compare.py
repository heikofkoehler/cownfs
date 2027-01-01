#!/usr/bin/env python3
"""Compare the results of a conformance run with the list of expected failures.

compare.py [--update] <list> <image|object> < results.tsv

results.tsv has lines "<name> TAB <pass|fail|skip> TAB <message>".

A line of the list is

    <name> <where> <item> <reason, to the end of the line>

name    as in the results; "chown/00.t:3,12-19" stands for the numbers 3 and
        12 to 19
where   both, image or object: the servers it fails on
item    the item of docs/plan.md that will make it pass; "-" if it stays like
        this on purpose; "open" if it is a fault that no item covers yet
reason  why it fails, or why that is right

"# at least <n>" says how many tests must have passed or failed. Lines after
"# unstable" have the same form, but are only reported: tests whose result
changes from run to run.

Exit status 1 if anything differs. --update prints a list that fits the
results; its new lines have the reason TODO, which is not accepted.
"""
import re
import sys

ITEM = re.compile(r"\d+\.\d+|V\d+\.\d+|-|open")
NUMBERS = re.compile(r"(.+\.t:)(\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*)")


def names(name):
    m = NUMBERS.fullmatch(name)
    if not m:
        return [name]
    out = []
    for part in m[2].split(","):
        first, _, last = part.partition("-")
        out += [m[1] + str(n) for n in range(int(first), int(last or first) + 1)]
    return out


class Line:
    def __init__(self, text, unstable):
        fields = text.split(None, 3)
        self.name = fields[0]
        self.where = fields[1] if len(fields) > 1 else ""
        self.item = fields[2] if len(fields) > 2 else ""
        self.reason = fields[3].strip() if len(fields) > 3 else ""
        self.names = names(self.name)
        self.unstable = unstable

    def error(self):
        if self.where not in ("both", "image", "object"):
            return "the second field must be both, image or object"
        if not ITEM.fullmatch(self.item):
            return "no item"
        if not self.reason or self.reason.startswith("TODO"):
            return "no reason"
        if not self.names:
            return "an empty range"
        return None

    def on(self, server):
        return self.where in ("both", server)


def read_list(text):
    """Returns the lines, the minimum number of tests, and what is wrong."""
    lines, least, errors = [], 0, []
    unstable = False
    for number, row in enumerate(text.splitlines(), 1):
        row = row.strip()
        if m := re.fullmatch(r"# at least (\d+)", row):
            least = int(m[1])
        elif row == "# unstable":
            unstable = True
        elif row and not row.startswith("#"):
            line = Line(row, unstable)
            lines.append(line)
            if error := line.error():
                errors.append(f"line {number}, {line.name}: {error}")
    if least == 0:
        errors.append('no line "# at least <n>"')
    for server in ("image", "object"):
        seen = set()
        for line in lines:
            if line.on(server):
                for name in line.names:
                    if name in seen:
                        errors.append(f"{name} is listed twice for {server}")
                    seen.add(name)
    return lines, least, errors


def read_results(text):
    results, errors = {}, []
    for row in text.splitlines():
        name, word, message = (row.split("\t", 2) + ["", ""])[:3]
        if word not in ("pass", "fail", "skip"):
            errors.append(f"not a result: {row!r}")
        elif name in results:
            errors.append(f"two results for {name}")
        else:
            results[name] = (word, message)
    return results, errors


def compare(lines, least, results, server):
    """Returns the differences and the notes, as lines of text."""
    expected, unstable = {}, {}
    for line in lines:
        if line.on(server):
            for name in line.names:
                (unstable if line.unstable else expected)[name] = line
    wrong, notes = [], []
    ran = sum(word != "skip" for word, _ in results.values())
    if ran < max(least, 1):
        wrong.append(f"only {ran} tests ran, at least {least} should")
    for name, (word, message) in results.items():
        if name in unstable:
            notes.append(f"unstable: {name}: {word}  {message}".rstrip())
        elif word == "fail" and name not in expected:
            wrong.append(f"failed, not listed: {name}  {message}")
        elif word == "pass" and name in expected:
            wrong.append(f"listed, but passes: {name}  (item {expected[name].item})")
    for name in expected:
        if name not in results:
            wrong.append(f"listed, but did not run: {name}")
        elif results[name][0] == "skip":
            wrong.append(f"listed, but skipped: {name}  {results[name][1]}")
    return wrong, notes


def join(found, width=80):
    """The reverse of names(): a.t:1, a.t:2, a.t:5 -> a.t:1-2,5. Begins a new
    one when it gets too long for a line."""
    out = []                    # [file, [[first, last], ...]] or [name, None]
    for name in found:
        m = re.fullmatch(r"(.+\.t:)(\d+)", name)
        if not m:
            out.append([name, None])
            continue
        n = int(m[2])
        if not out or out[-1][0] != m[1] or len(spell(out[-1])) > width:
            out.append([m[1], [[n, n]]])
        elif out[-1][1][-1][1] == n - 1:
            out[-1][1][-1][1] = n
        else:
            out[-1][1].append([n, n])
    return [spell(o) for o in out]


def spell(entry):
    name, parts = entry
    return name + ",".join(str(a) if a == b else f"{a}-{b}" for a, b in parts or [])


def update(old, results, server):
    """The list with the lines that no longer fit taken out, or split, and the
    new failures added."""
    other = {"image": "object", "object": "image"}[server]
    out, unstable, known = [], [], set()
    rows = out
    for row in old.splitlines():
        if row.strip() == "# unstable":
            rows = unstable
        if not row.strip() or row.startswith("#"):
            rows.append(row)
            continue
        line = Line(row, rows is unstable)
        if line.unstable or not line.on(server):
            rows.append(row)
            if line.unstable:
                known.update(line.names)
            continue
        known.update(line.names)
        good = [n for n in line.names if results.get(n, ("",))[0] == "fail"]
        if good == line.names:
            rows.append(row)
            continue
        for name in join(good):
            rows.append(f"{name} {line.where} {line.item} {line.reason}")
        if line.where == "both":
            for name in join([n for n in line.names if n not in good]):
                rows.append(f"{name} {other} {line.item} {line.reason}")
    new = [n for n, (word, _) in results.items() if word == "fail" and n not in known]
    for name in join(new):
        first = names(name)[0]
        out.append(f"{name} {server} - TODO {results[first][1]}")
    return "\n".join(out + unstable)


def main():
    args = sys.argv[1:]
    propose = "--update" in args
    if propose:
        args.remove("--update")
    if len(args) != 2 or args[1] not in ("image", "object"):
        sys.exit(__doc__)
    with open(args[0]) as fd:
        text = fd.read()
    results, bad = read_results(sys.stdin.read())
    if propose:
        print(update(text, results, args[1]))
        return
    lines, least, errors = read_list(text)
    wrong, notes = compare(lines, least, results, args[1])
    for note in notes:
        print(note)
    for error in errors + bad + wrong:
        print(error)
    words = [word for word, _ in results.values()]
    print(f"{words.count('pass')} passed, {words.count('fail')} failed, "
          f"{words.count('skip')} skipped; {len(errors + bad + wrong)} differences")
    sys.exit(1 if errors or bad or wrong else 0)


if __name__ == "__main__":
    main()
