#!/usr/bin/env python3
"""Write the slides and their notes to site/architecture/index.html.

The order of the slides comes from deck.json. The text of each <aside> is shown
below its slide. The page itself is styled in site/architecture/page.css.
"""
import html
import json
import re
from pathlib import Path

here = Path(__file__).resolve().parent
out = here.parents[2] / "site" / "architecture" / "index.html"
deck = json.loads((here / "deck.json").read_text())


def scoped(css):
    """Put .slide before every selector, so that the styles stay in the slides."""
    lines = []
    for line in css.splitlines():
        if line.startswith("@"):
            lines.append(line)
        else:
            lines.append(re.sub(
                r"([^{}]+)(\{[^}]*\})",
                lambda m: ", ".join(f".slide {s.strip()}" for s in m[1].split(",")) + " " + m[2],
                line,
            ))
    return "\n".join(lines)


fonts = "\n".join(
    f'<link rel="stylesheet" href="{html.escape(f["href"])}">' for f in deck["faces"].values()
)
count = len(deck["order"])
slides = []
for number, name in enumerate(deck["order"], 1):
    text = (here / "slides" / f"{name}.html").read_text().strip()
    notes = re.search(r"<aside>(.*?)</aside>\n?", text, re.S)
    text = text.replace(notes[0], "").replace(f'<section id="{name}"', "<section")
    slides.append(f"""<figure class="item" id="{name}">
<div class="frame" tabindex="0" role="group" aria-label="Slide {number} of {count}"><div class="slide">
{text}
</div></div>
<figcaption class="notes"><a class="number" href="#{name}" aria-label="Link to slide {number}">{number}</a><p class="note">{notes[1].strip()}</p></figcaption>
</figure>""")

out.write_text(f"""<!doctype html>
<!-- Written by docs/slides/architecture/build.py. Change the slides there. -->
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ChurnFS architecture in {count} slides</title>
<meta name="description" content="How ChurnFS works: the crash-safe copy-on-write engine, the NFSv4.0 server, object storage and the cluster, in {count} slides with notes.">
<meta property="og:title" content="ChurnFS architecture">
<meta property="og:description" content="The crash-safe engine, the NFSv4.0 server, object storage and the cluster, in {count} slides with notes.">
<meta property="og:type" content="website">
<meta name="theme-color" content="#FDEFCF">
<link rel="icon" href="../favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Anybody:wdth,wght@50..150,100..900&amp;family=Red+Hat+Text:wght@400..700&amp;display=swap">
{fonts}
<link rel="stylesheet" href="page.css">
<style>
{scoped((here / "deck.css").read_text())}
</style>
</head>
<body>
<header class="top">
  <div class="wrap bar">
    <a class="wordmark" href="../">ChurnFS</a>
    <nav class="nav" aria-label="Main">
      <a class="navlink" href="../">Home</a>
      <a class="navlink" href="https://github.com/heikofkoehler/churnfs/blob/main/docs/architecture.md">Full document</a>
      <a class="navlink" href="https://github.com/heikofkoehler/churnfs">GitHub</a>
    </nav>
  </div>
  <div class="wrap intro">
    <h1 class="title">Architecture in {count} slides</h1>
    <p class="lede">How the engine commits, what the NFS server remembers, how the same engine runs on object storage, and how a cluster gives each volume one writer.</p>
    <p class="lede"><button class="btn" id="present" type="button" hidden>Present full screen</button></p>
  </div>
</header>
<main class="wrap deck">
{chr(10).join(slides)}
</main>
<footer class="wrap foot"><a class="navlink" href="../">Back to the ChurnFS home page</a></footer>
<script src="page.js"></script>
</body>
</html>
""")
