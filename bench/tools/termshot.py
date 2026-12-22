#!/usr/bin/env python3
"""Render captured terminal text to a terminal-style PNG.  usage: termshot.py in.txt out.png "title" [max_lines]
The input is real command output captured during the runs (ANSI codes stripped). Secrets are never captured."""
import re, sys
from PIL import Image, ImageDraw, ImageFont

src, out, title = sys.argv[1], sys.argv[2], sys.argv[3]
maxl = int(sys.argv[4]) if len(sys.argv) > 4 else 60
txt = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", open(src, encoding="utf-8", errors="replace").read()).replace("\t", "    ")
lines = txt.rstrip("\n").split("\n")
if len(lines) > maxl:
    lines = lines[:maxl - 1] + [f"... ({len(lines) - maxl + 1} more lines)"]
mono = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf", 22)
cjk = None
for p in ["/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc", "/usr/share/fonts/opentype/noto/NotoSerifCJK-Regular.ttc"]:
    try: cjk = ImageFont.truetype(p, 22); break
    except Exception: pass
cw, lh = mono.getlength("M"), 30
width = int(max(1280, min(2400, max((len(l) for l in lines), default=80) * cw + 60)))
height = 56 + len(lines) * lh + 30
img = Image.new("RGB", (width, height), (30, 32, 40))
d = ImageDraw.Draw(img)
d.rectangle([0, 0, width, 40], fill=(52, 55, 66))
for i, c in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
    d.ellipse([16 + i * 26, 12, 32 + i * 26, 28], fill=c)
tf = cjk or mono
d.text((110, 8), title, font=tf, fill=(200, 200, 210))
y = 52
for l in lines:
    x = 24
    col = (220, 223, 228)
    if l.startswith("$ "): col = (126, 231, 135)
    elif re.search(r"\b(Error|ERROR|failed|CrashLoop|Terminating|DOWN)\b", l): col = (255, 123, 114)
    elif re.search(r"\b(Running|Ready|UP|passed|✓)\b", l): col = (220, 223, 228)
    for ch in l:
        f = mono if (ord(ch) < 0x2E80 or cjk is None) else cjk
        d.text((x, y), ch, font=f, fill=col)
        x += f.getlength(ch)
    y += lh
img.save(out)
print(out, img.size)
