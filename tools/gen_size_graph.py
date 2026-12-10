#!/usr/bin/env python3
"""
tools/gen_size_graph.py

Parse the size-comparison table from README.md (between <!-- SIZE_START -->
and <!-- SIZE_END --> markers) and produce docs/size_comparison.png —
a two-panel grouped horizontal bar chart comparing serialised byte-sizes
for msgpack, JSON text, and JSONB binary.

Usage:
    python3 tools/gen_size_graph.py
    python3 tools/gen_size_graph.py --readme PATH --out PATH
"""

import re, sys, argparse
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--readme", default=None)
parser.add_argument("--out",    default=None)
args = parser.parse_args()

script_dir  = Path(__file__).parent
repo_root   = script_dir.parent
readme_path = Path(args.readme) if args.readme else repo_root / "README.md"
out_path    = Path(args.out)    if args.out    else repo_root / "docs" / "size_comparison.png"

# ---------------------------------------------------------------------------
# Parse README
# ---------------------------------------------------------------------------
text = readme_path.read_text(encoding="utf-8")
m = re.search(r"<!-- SIZE_START -->(.*?)<!-- SIZE_END -->", text, re.DOTALL)
if not m:
    sys.exit("ERROR: <!-- SIZE_START --> ... <!-- SIZE_END --> not found in README")

section = m.group(1)

platform_m = re.search(r"> Platform: (.+)", section)
platform   = platform_m.group(1).strip() if platform_m else ""

# Parse rows: label | mp | json | jsonb | ... (ignore ratio columns)
row_re = re.compile(
    r"^\|\s*(?P<label>[^|]+?)\s*\|\s*(?P<mp>[0-9]+)\s*\|\s*(?P<js>[0-9]+)\s*\|\s*(?P<jb>[0-9n/a]+)",
    re.MULTILINE,
)

def parse_int(s):
    s = s.strip()
    try:
        return int(s)
    except ValueError:
        return None

rows = []
for match in row_re.finditer(section):
    label = match.group("label").strip()
    mp = parse_int(match.group("mp"))
    js = parse_int(match.group("js"))
    jb = parse_int(match.group("jb"))
    if mp is not None:
        rows.append((label, mp, js, jb))

if not rows:
    sys.exit("ERROR: No data rows found in size table")

# ---------------------------------------------------------------------------
# Split into two panels:
#   Panel A – Scalars & small containers (mp <= 34 B)
#   Panel B – Structured records & arrays (mp > 34 B)
# ---------------------------------------------------------------------------
panel_a = [(l, mp, js, jb) for l, mp, js, jb in rows if mp <= 34]
panel_b = [(l, mp, js, jb) for l, mp, js, jb in rows if mp  > 34]

# ---------------------------------------------------------------------------
# Plot
# ---------------------------------------------------------------------------
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np

# Palette matching docs/repo.png & site/assets/img/logo.svg
C_MP    = "#0b6bcb"   # signature blue
C_JSON  = "#e67700"   # warm amber
C_JSONB = "#0f766e"   # deep teal
C_TEXT  = "#0f172a"
C_MUTED = "#475569"
C_GRID  = "#e2e8f0"
C_WIN   = "#047857"
BAR_H   = 0.25

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["DejaVu Sans", "Helvetica", "Arial"],
    "axes.edgecolor": "#cbd5e1",
    "axes.linewidth": 0.8,
})

def draw_panel(ax, panel_rows, title):
    labels  = [r[0] for r in panel_rows]
    mps     = [r[1] for r in panel_rows]
    jss     = [r[2] if r[2] is not None else 0 for r in panel_rows]
    jbs     = [r[3] if r[3] is not None else 0 for r in panel_rows]
    jbs_raw = [r[3] for r in panel_rows]

    n = len(labels)
    y = np.arange(n)
    xmax = max(mps + [v for v in jss + jbs if v > 0]) * 1.38
    pad = xmax * 0.014

    ax.set_facecolor("#ffffff")
    ax.grid(axis="x", linestyle="--", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)

    ax.barh(y - BAR_H, mps, BAR_H * 0.90, color=C_MP,    zorder=3)
    ax.barh(y,         jss, BAR_H * 0.90, color=C_JSON,  zorder=3)
    ax.barh(y + BAR_H, jbs, BAR_H * 0.90, color=C_JSONB, zorder=3)

    for i, (mp, js, jb_raw) in enumerate(zip(mps, jss, jbs_raw)):
        note = ""
        col = C_MP
        if jb_raw and jb_raw > 0:
            pct = (mp / jb_raw - 1.0) * 100.0
            if pct <= -5:
                note = f"  ({pct:.0f}% vs JSONB)"
                col = C_WIN
            elif pct >= 5:
                note = f"  (+{pct:.0f}% vs JSONB)"
        ax.text(mp + pad, i - BAR_H, f"{mp} B{note}", va="center",
                fontsize=7.6, fontweight="bold", color=col)
        if js:
            ax.text(js + pad, i, f"{js} B", va="center", fontsize=7.2, color=C_JSON)
        if jb_raw is not None and jb_raw > 0:
            ax.text(jb_raw + pad, i + BAR_H, f"{jb_raw} B", va="center",
                    fontsize=7.2, color=C_JSONB)

    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=8.4, fontweight="semibold", color=C_TEXT)
    ax.invert_yaxis()
    ax.set_xlabel("bytes (lower is more compact)", fontsize=8.5, color=C_MUTED, labelpad=5)
    ax.set_title(title, fontsize=10.5, fontweight="bold", color=C_TEXT, pad=8, loc="left")
    ax.tick_params(axis="x", labelsize=8, colors=C_MUTED)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_xlim(left=0, right=xmax)

n_a, n_b = len(panel_a), max(len(panel_b), 1)
fig, axes = plt.subplots(
    2, 1,
    figsize=(11.5, (n_a + n_b) * 0.44 + 2.4),
    dpi=180,
    gridspec_kw={"height_ratios": [n_a, n_b], "hspace": 0.28},
)
fig.patch.set_facecolor("#ffffff")

draw_panel(axes[0], panel_a, "Scalars & Small Containers  (bytes — lower is more compact)")

if panel_b:
    draw_panel(axes[1], panel_b, "Structured Records & Arrays  (bytes — lower is more compact)")
else:
    axes[1].set_visible(False)

legend_handles = [
    mpatches.Patch(color=C_MP,    label="msgpack"),
    mpatches.Patch(color=C_JSON,  label="JSON text"),
    mpatches.Patch(color=C_JSONB, label="JSONB binary"),
]
fig.legend(handles=legend_handles, loc="upper right",
           fontsize=9, frameon=True, facecolor="#f8fafc", edgecolor="#e2e8f0",
           ncol=3, bbox_to_anchor=(0.985, 0.985))

fig.suptitle(f"Serialised-size comparison — {platform}",
             fontsize=13, fontweight="bold", color=C_TEXT, x=0.04, ha="left", y=0.982)

fig.subplots_adjust(top=0.94, bottom=0.04, left=0.26, right=0.97)
out_path.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(out_path, dpi=180, bbox_inches="tight", facecolor="#ffffff")
print(f"Saved: {out_path}")
