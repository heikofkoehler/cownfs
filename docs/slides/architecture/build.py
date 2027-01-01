#!/usr/bin/env python3
"""Put the slides into one page, index.html, in the order of deck.json."""
import json
from pathlib import Path

here = Path(__file__).parent
deck = json.loads((here / "deck.json").read_text())
fonts = "\n".join(
    f'<link rel="stylesheet" href="{f["href"]}">' for f in deck["faces"].values()
)
slides = "\n".join(
    (here / "slides" / f"{s}.html").read_text().strip() for s in deck["order"]
)
(here / "index.html").write_text(f"""<!doctype html>
<html lang="en">
<meta charset="utf-8">
<title>{deck["title"]}</title>
{fonts}
<style>
{(here / "deck.css").read_text()}
/* Only for this page: the slides one below the other, as wide as the window. */
body {{ margin:0; background:#555; }}
section {{ position:relative; width:1920px; height:1080px; box-sizing:border-box; overflow:hidden; margin-bottom:24px; }}
aside {{ display:none; }}
</style>
{slides}
<script>
const fit = () => document.querySelectorAll('section').forEach(
  s => s.style.zoom = document.documentElement.clientWidth / 1920);
addEventListener('resize', fit);
fit();
</script>
</html>
""")
