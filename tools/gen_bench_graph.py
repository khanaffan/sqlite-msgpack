#!/usr/bin/env python3
"""
tools/gen_bench_graph.py

Parse the benchmark table from README.md (between <!-- BENCH_START --> and
<!-- BENCH_END --> markers) and produce docs/bench.png — a two-panel
grouped horizontal bar chart comparing msgpack, JSON, and JSONB.

Usage:
    python3 tools/gen_bench_graph.py                   # reads README.md, writes docs/bench.png
    python3 tools/gen_bench_graph.py --readme PATH     # custom README location
    python3 tools/gen_bench_graph.py --out PATH        # custom output PNG path

This script is also invoked by the CMake `bench_graph` target.
"""

import re
import sys
import argparse
from pathlib import Path

# ---------------------------------------------------------------------------
# Parse args
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser(description="Generate bench.png from README bench table")
parser.add_argument("--readme", default=None,
                    help="Path to README.md (default: <script-dir>/../README.md)")
parser.add_argument("--out", default=None,
                    help="Output PNG path (default: <script-dir>/../docs/bench.png)")
args = parser.parse_args()

script_dir = Path(__file__).parent
repo_root  = script_dir.parent
readme_path = Path(args.readme) if args.readme else repo_root / "README.md"
out_path    = Path(args.out)    if args.out    else repo_root / "docs" / "bench.png"

# ---------------------------------------------------------------------------
# Read & extract bench table from README
# ---------------------------------------------------------------------------
text = readme_path.read_text(encoding="utf-8")
m = re.search(r"<!-- BENCH_START -->(.*?)<!-- BENCH_END -->", text, re.DOTALL)
if not m:
    sys.exit("ERROR: Could not find <!-- BENCH_START --> ... <!-- BENCH_END --> in README")

bench_section = m.group(1)

# Extract platform line for subtitle
platform_m = re.search(r"> Platform: (.+)", bench_section)
platform   = platform_m.group(1).strip() if platform_m else ""

# Parse every data row  (skip header and separator)
row_re = re.compile(
    r"^\|\s*(?P<op>[^|]+?)\s*\|\s*(?P<mp>[0-9.]+)\s*\|\s*(?P<js>[0-9.n/a]+)\s*\|\s*(?P<jb>[0-9.n/a]+)\s*\|",
    re.MULTILINE,
)

def parse_val(s):
    s = s.strip()
    try:
        return float(s)
    except ValueError:
        return None  # "n/a"

rows = []
for match in row_re.finditer(bench_section):
    op = match.group("op").strip()
    mp = parse_val(match.group("mp"))
    js = parse_val(match.group("js"))
    jb = parse_val(match.group("jb"))
    if mp is not None:
        rows.append((op, mp, js, jb))

if not rows:
    sys.exit("ERROR: No data rows found in bench table")

# ---------------------------------------------------------------------------
# Split into three clean scale-matched panels:
#   Panel A – Core scalar & document ops  (max <= 1 000 ns)
#   Panel B – Iteration & ~4 KB strings   (1 000 < max < 15 000 ns, or "~4 KB" / "each")
#   Panel C – 1,000-row aggregations      (max >= 15 000 ns, displayed in µs)
# ---------------------------------------------------------------------------
def row_max(r):
    vals = [v for v in (r[1], r[2], r[3]) if v is not None]
    return max(vals) if vals else 0.0

panel_a = []
panel_b = []
panel_c = []
for r in rows:
    op = r[0]
    mx = row_max(r)
    if mx >= 15000:
        panel_c.append(r)
    elif "~4 KB" in op or "each" in op.lower() or mx > 1000:
        panel_b.append(r)
    else:
        panel_a.append(r)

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

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["DejaVu Sans", "Helvetica", "Arial"],
    "axes.edgecolor": "#cbd5e1",
    "axes.linewidth": 0.8,
})

def draw_panel(ax, panel_rows, title, xlabel, scale=1.0, unit="ns"):
    ops = [r[0] for r in panel_rows]
    n   = len(ops)
    y   = np.arange(n)

    all_vals = [v / scale for r in panel_rows for v in (r[1], r[2], r[3]) if v is not None]
    xmax = (max(all_vals) if all_vals else 1.0) * 1.38
    pad  = xmax * 0.014

    ax.set_facecolor("#ffffff")
    ax.grid(axis="x", linestyle="--", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)

    BAR_H = 0.24
    for i, (op, mp, js, jb) in enumerate(panel_rows):
        # Collect present series so 2-bar rows (e.g. from_json/to_json) sit centered with no "n/a" gap
        series = [("mp", mp / scale, C_MP)]
        if js is not None:
            series.append(("js", js / scale, C_JSON))
        if jb is not None:
            series.append(("jb", jb / scale, C_JSONB))

        m = len(series)
        offsets = [(k - (m - 1) / 2.0) * BAR_H for k in range(m)]
        for (key, val, col), off in zip(series, offsets):
            ax.barh(i + off, val, BAR_H * 0.90, color=col, zorder=3, edgecolor="none")
            lbl = f"{val:.1f} {unit}" if scale > 1.0 else f"{val:.0f} {unit}"
            if key == "mp":
                # Append concise speedup note vs JSON (or JSONB if JSON is n/a)
                if js is not None and mp > 0:
                    ratio = js / mp
                    note = f"  ({ratio:.2f}× vs JSON)"
                    lbl_col = C_WIN if ratio >= 1.05 else C_MP
                elif jb is not None and mp > 0:
                    ratio = jb / mp
                    note = f"  ({ratio:.2f}× vs JSONB)"
                    lbl_col = C_WIN if ratio >= 1.05 else C_MP
                else:
                    note = ""
                    lbl_col = C_MP
                ax.text(val + pad, i + off, lbl + note, va="center",
                        fontsize=7.8, fontweight="bold", color=lbl_col)
            else:
                ax.text(val + pad, i + off, lbl, va="center",
                        fontsize=7.4, color=col)

    ax.set_yticks(y)
    ax.set_yticklabels(ops, fontsize=8.8, fontweight="semibold", color=C_TEXT)
    ax.invert_yaxis()
    ax.set_xlabel(xlabel, fontsize=8.5, color=C_MUTED, labelpad=5)
    ax.set_title(title, fontsize=10.5, fontweight="bold", color=C_TEXT, pad=8, loc="left")
    ax.tick_params(axis="x", labelsize=8, colors=C_MUTED)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_xlim(left=0, right=xmax)

active_panels = []
if panel_a:
    active_panels.append((panel_a, "Scalar & Document Operations  (ns/op — lower is faster)",
                          "nanoseconds per operation", 1.0, "ns"))
if panel_b:
    active_panels.append((panel_b, "Iteration & ~4 KB String Conversion  (ns/op — lower is faster)",
                          "nanoseconds per operation", 1.0, "ns"))
if panel_c:
    active_panels.append((panel_c, "1,000-Row Aggregations  (µs/op — lower is faster)",
                          "microseconds per operation", 1000.0, "µs"))

ratios = [max(len(p[0]), 1.6) for p in active_panels]
total_rows = sum(len(p[0]) for p in active_panels)
fig_h = max(6.5, total_rows * 0.56 + len(active_panels) * 1.15 + 1.2)

fig, axes = plt.subplots(
    len(active_panels), 1,
    figsize=(11.5, fig_h),
    dpi=180,
    gridspec_kw={"height_ratios": ratios, "hspace": 0.42},
)
fig.patch.set_facecolor("#ffffff")
if len(active_panels) == 1:
    axes = [axes]

for ax, (prows, title, xlabel, scale, unit) in zip(axes, active_panels):
    draw_panel(ax, prows, title, xlabel, scale=scale, unit=unit)

legend_handles = [
    mpatches.Patch(color=C_MP,    label="msgpack"),
    mpatches.Patch(color=C_JSON,  label="JSON text"),
    mpatches.Patch(color=C_JSONB, label="JSONB binary"),
]
fig.legend(handles=legend_handles, loc="upper right",
           fontsize=9, frameon=True, facecolor="#f8fafc", edgecolor="#e2e8f0",
           ncol=3, bbox_to_anchor=(0.985, 0.985))

fig.suptitle(f"sqlite-msgpack vs JSON vs JSONB — {platform}",
             fontsize=13, fontweight="bold", color=C_TEXT, x=0.04, ha="left", y=0.982)

fig.subplots_adjust(top=0.935, bottom=0.04, left=0.25, right=0.97)

out_path.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(out_path, dpi=180, bbox_inches="tight", facecolor="#ffffff")
print(f"Saved: {out_path}")
