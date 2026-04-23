#!/usr/bin/env python3

import re
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg") 
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker


_ROW_RE = re.compile(
    r"^\s*(\d+)"           
    r"\s+([\d.]+)"         
    r"\s+([\d.]+)"         
    r"\s+([\d.]+)"         
    r"\s+([\d.]+)"         
    r"\s+([\d.]+)"         
    r"\s*$"
)


def parse_result(path: Path):
    rows = []
    with path.open() as fh:
        for line in fh:
            m = _ROW_RE.match(line)
            if m:
                rows.append({
                    "clients":    int(m.group(1)),
                    "lat_avg":  float(m.group(2)),
                    "lat_p50":  float(m.group(3)),
                    "lat_p90":  float(m.group(4)),
                    "lat_p99":  float(m.group(5)),
                    "tput":     float(m.group(6)),
                })
    if not rows:
        sys.exit(f"No data rows found in {path}. "
                 "Make sure the file was produced by tput.")
    rows.sort(key=lambda r: r["tput"])
    return rows


SERIES = [
    ("lat_avg", "latAvg", "o", "#4C72B0"),
    ("lat_p50", "latP50", "s", "#55A868"),
    ("lat_p90", "latP90", "^", "#C44E52"),
    ("lat_p99", "latP99", "D", "#8172B2"),
]


def plot(rows, out_path: Path):
    tput   = [r["tput"]   for r in rows]
    labels = [str(r["clients"]) for r in rows]

    fig, ax = plt.subplots(figsize=(9, 5.5))

    for key, name, marker, color in SERIES:
        lats = [r[key] for r in rows]
        ax.plot(
            tput, lats,
            marker=marker,
            label=name,
            color=color,
            linewidth=1.8,
            markersize=7,
            markeredgewidth=0.8,
            markeredgecolor="white",
        )

    for r in rows:
        ax.annotate(
            f"n={r['clients']}",
            xy=(r["tput"], r["lat_p99"]),
            xytext=(4, 6),
            textcoords="offset points",
            fontsize=7.5,
            color="#444444",
        )

    ax.set_xlabel("Throughput (ops/sec)", fontsize=12)
    ax.set_ylabel("Latency (ms)", fontsize=12)
    ax.set_title("Latency vs Throughput", fontsize=14, fontweight="bold")

    ax.xaxis.set_major_formatter(ticker.FuncFormatter(
        lambda v, _: f"{v:,.0f}"))
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(
        lambda v, _: f"{v:.1f}"))

    ax.grid(True, linestyle="--", linewidth=0.6, alpha=0.6)
    ax.set_axisbelow(True)

    ax.legend(title="Metric", fontsize=10, title_fontsize=10,
              framealpha=0.9, loc="upper left")

    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=150)
    print(f"Plot saved to {out_path}")


if __name__ == "__main__":
    result_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("result.txt")
    if not result_path.exists():
        sys.exit(f"File not found: {result_path}")

    out_path = Path(__file__).parent / "lat-tput.png"

    rows = parse_result(result_path)
    print(f"Parsed {len(rows)} data point(s) from {result_path}:")
    print(f"  {'clients':>8}  {'latAvg':>8}  {'latP50':>8}  "
          f"{'latP90':>8}  {'latP99':>8}  {'tput':>10}")
    for r in rows:
        print(f"  {r['clients']:>8}  {r['lat_avg']:>8.2f}  {r['lat_p50']:>8.2f}  "
              f"{r['lat_p90']:>8.2f}  {r['lat_p99']:>8.2f}  {r['tput']:>10.1f}")

    plot(rows, out_path)