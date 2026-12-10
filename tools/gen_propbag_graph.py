#!/usr/bin/env python3
"""
tools/gen_propbag_graph.py

Parse the Property-bag benchmark tables from README.md (between
<!-- PROPBAG_BENCH_START --> and <!-- PROPBAG_BENCH_END --> markers)
and produce docs/propbag_bench.png — a clean 2-panel chart showing:
  Left : Flat-read latency (5,000 rows, ms, lower = faster) + speedup vs JSONB
  Right: Encoded payload size (bytes/row, lower = smaller)  + savings vs JSONB

Usage:
    python3 tools/gen_propbag_graph.py
    python3 tools/gen_propbag_graph.py --readme PATH --out PATH
"""

import re
import sys
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np

parser = argparse.ArgumentParser()
parser.add_argument("--readme", default=None)
parser.add_argument("--out", default=None)
args = parser.parse_args()

script_dir = Path(__file__).parent
repo_root = script_dir.parent
readme_path = Path(args.readme) if args.readme else repo_root / "README.md"
out_path = Path(args.out) if args.out else repo_root / "docs" / "propbag_bench.png"

text = readme_path.read_text(encoding="utf-8")
m = re.search(r"<!-- PROPBAG_BENCH_START -->(.*?)<!-- PROPBAG_BENCH_END -->", text, re.DOTALL)
if not m:
    sys.exit("ERROR: <!-- PROPBAG_BENCH_START --> ... <!-- PROPBAG_BENCH_END --> not found in README")

section = m.group(1)

platform_m = re.search(r"> Platform:\s*(.+)", section)
platform = platform_m.group(1).strip() if platform_m else ""

# Parse Flat Read table rows: | workload | vtab ms | prop_get ms | mp_extract ms | jsonb ms | speedup |
read_re = re.compile(
    r"^\|\s*(?P<label>[^|]+?)\s*\|\s*(?P<vtab>[0-9.]+)\s*ms\s*\|\s*(?P<pget>[0-9.]+)\s*ms\s*\|\s*(?P<mp>[0-9.]+)\s*ms\s*\|\s*(?P<jb>[0-9.]+)\s*ms\s*\|\s*(?P<spd>[^|]+?)\s*\|",
    re.MULTILINE,
)
read_rows = []
for rm in read_re.finditer(section):
    read_rows.append((
        rm.group("label").strip(),
        float(rm.group("vtab")),
        float(rm.group("pget")),
        float(rm.group("mp")),
        float(rm.group("jb")),
        rm.group("spd").strip(),
    ))

# Parse Size table rows: | workload | int B | str B | jsonb B | json B | savings |
size_re = re.compile(
    r"^\|\s*(?P<label>[^|]+?)\s*\|\s*(?P<intb>[0-9.]+)\s*B\s*\|\s*(?P<strb>[0-9.]+)\s*B\s*\|\s*(?P<jb>[0-9.]+)\s*B\s*\|\s*(?P<js>[0-9.]+)\s*B\s*\|\s*(?P<sav>[^|]+?)\s*\|",
    re.MULTILINE,
)
size_rows = []
for sm in size_re.finditer(section):
    size_rows.append((
        sm.group("label").strip(),
        float(sm.group("intb")),
        float(sm.group("strb")),
        float(sm.group("jb")),
        float(sm.group("js")),
        sm.group("sav").strip(),
    ))

if not read_rows or not size_rows:
    sys.exit("ERROR: Could not parse propbag read or size tables")

# Palette matching docs/repo.png & site/assets/img/logo.svg
C_VTAB = "#0b6bcb"   # signature blue
C_PGET = "#60a5fa"   # sky blue
C_MPSTR = "#d6336c"  # signature rose
C_JSONB = "#0f766e"  # deep teal
C_JSON = "#e67700"   # warm amber
C_TEXT = "#0f172a"
C_MUTED = "#475569"
C_GRID = "#e2e8f0"
C_WIN = "#047857"

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["DejaVu Sans", "Helvetica", "Arial"],
    "axes.edgecolor": "#cbd5e1",
    "axes.linewidth": 0.8,
})

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.4), dpi=180)
fig.patch.set_facecolor("#ffffff")

# ---- Left Panel: Flat Read Latency (ms) ----
labels1 = [r[0] for r in read_rows]
vtab_ms = [r[1] for r in read_rows]
mp_ms = [r[3] for r in read_rows]
jb_ms = [r[4] for r in read_rows]

y = np.arange(len(labels1))
h = 0.25

ax1.set_facecolor("#ffffff")
ax1.grid(axis="x", linestyle="--", color=C_GRID, linewidth=0.8, zorder=0)
ax1.set_axisbelow(True)

ax1.barh(y - h, vtab_ms, h, color=C_VTAB, label="msgpack_props (vtab)", zorder=3, edgecolor="none")
ax1.barh(y,     mp_ms,   h, color=C_MPSTR, label="msgpack_extract (×K)", zorder=3, edgecolor="none")
ax1.barh(y + h, jb_ms,   h, color=C_JSONB, label="jsonb_extract (×K)", zorder=3, edgecolor="none")

xmax1 = max(max(vtab_ms), max(mp_ms), max(jb_ms)) * 1.32
pad1 = xmax1 * 0.015

for i, (vt, mp, jb) in enumerate(zip(vtab_ms, mp_ms, jb_ms)):
    spd = jb / vt if vt > 0 else 0
    ax1.text(vt + pad1, i - h, f"{vt:.1f} ms  ({spd:.1f}× vs JSONB)",
             va="center", fontsize=8.2, fontweight="bold", color=C_VTAB)
    ax1.text(mp + pad1, i, f"{mp:.1f} ms", va="center", fontsize=7.6, color=C_MPSTR)
    ax1.text(jb + pad1, i + h, f"{jb:.1f} ms", va="center", fontsize=7.6, color=C_JSONB)

ax1.set_yticks(y)
ax1.set_yticklabels(labels1, fontsize=9, fontweight="semibold", color=C_TEXT)
ax1.invert_yaxis()
ax1.set_xlim(0, xmax1)
ax1.set_xlabel("Total query time for 5,000 rows (ms — lower is faster)", fontsize=8.8, color=C_MUTED, labelpad=6)
ax1.set_title("Flat Read — Projecting All K Columns", fontsize=11, fontweight="bold", color=C_TEXT, pad=10, loc="left")
ax1.spines["top"].set_visible(False)
ax1.spines["right"].set_visible(False)
ax1.tick_params(axis="x", labelsize=8.2, colors=C_MUTED)
ax1.legend(loc="lower right", frameon=True, facecolor="#f8fafc", edgecolor="#e2e8f0", fontsize=8)

# ---- Right Panel: Payload Size (bytes/row) ----
labels2 = [r[0] for r in size_rows]
int_b = [r[1] for r in size_rows]
str_b = [r[2] for r in size_rows]
jb_b = [r[3] for r in size_rows]
js_b = [r[4] for r in size_rows]

y2 = np.arange(len(labels2))
h2 = 0.20

ax2.set_facecolor("#ffffff")
ax2.grid(axis="x", linestyle="--", color=C_GRID, linewidth=0.8, zorder=0)
ax2.set_axisbelow(True)

ax2.barh(y2 - 1.5*h2, int_b, h2, color=C_VTAB,  label="msgpack_prop (int keys)", zorder=3)
ax2.barh(y2 - 0.5*h2, str_b, h2, color=C_MPSTR, label="msgpack (string keys)", zorder=3)
ax2.barh(y2 + 0.5*h2, jb_b,  h2, color=C_JSONB, label="SQLite JSONB", zorder=3)
ax2.barh(y2 + 1.5*h2, js_b,  h2, color=C_JSON,  label="JSON text", zorder=3)

xmax2 = max(js_b) * 1.32
pad2 = xmax2 * 0.015

for i, (ib, sb, jb, js) in enumerate(zip(int_b, str_b, jb_b, js_b)):
    pct = (1.0 - ib / jb) * 100.0 if jb > 0 else 0
    ax2.text(ib + pad2, i - 1.5*h2, f"{ib:.0f} B  (-{pct:.0f}% vs JSONB)",
             va="center", fontsize=8.0, fontweight="bold", color=C_VTAB)
    ax2.text(sb + pad2, i - 0.5*h2, f"{sb:.0f} B", va="center", fontsize=7.4, color=C_MPSTR)
    ax2.text(jb + pad2, i + 0.5*h2, f"{jb:.0f} B", va="center", fontsize=7.4, color=C_JSONB)
    ax2.text(js + pad2, i + 1.5*h2, f"{js:.0f} B", va="center", fontsize=7.4, color=C_JSON)

ax2.set_yticks(y2)
ax2.set_yticklabels(labels2, fontsize=9, fontweight="semibold", color=C_TEXT)
ax2.invert_yaxis()
ax2.set_xlim(0, xmax2)
ax2.set_xlabel("Average encoded size per row (bytes — lower is smaller)", fontsize=8.8, color=C_MUTED, labelpad=6)
ax2.set_title("Encoded Payload Size per Row", fontsize=11, fontweight="bold", color=C_TEXT, pad=10, loc="left")
ax2.spines["top"].set_visible(False)
ax2.spines["right"].set_visible(False)
ax2.tick_params(axis="x", labelsize=8.2, colors=C_MUTED)
ax2.legend(loc="lower right", frameon=True, facecolor="#f8fafc", edgecolor="#e2e8f0", fontsize=8)

subtitle = f"Integer-keyed Property Bags & msgpack_props — {platform}" if platform else "Integer-keyed Property Bags & msgpack_props"
fig.suptitle(subtitle, fontsize=13, fontweight="bold", color=C_TEXT, y=0.99)

plt.tight_layout(rect=[0, 0, 1, 0.94])
out_path.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(out_path, dpi=180, bbox_inches="tight", facecolor="#ffffff")
print(f"Saved: {out_path}")
