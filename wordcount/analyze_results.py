#!/usr/bin/env python3
"""Turn results.csv into the numbers and charts for the report.

For every (label, input) it averages the successful runs and works out
    speedup    = time on the baseline (fewest VMs) / time on this configuration
    efficiency = speedup / (VMs here / VMs in the baseline)
    vs_python  = plain-Python time / time on this configuration
                 (above 1 = Hadoop is faster than the plain pipeline)

Usage (in the folder that has the CSV):
    python3 analyze_results.py results-gcp.csv
    python3 analyze_results.py results-gcp.csv results-laptop.csv --out summary

Writes summary.csv (always), and if matplotlib is installed
(Cloud Shell / laptop:  pip install matplotlib   or   sudo apt install python3-matplotlib):
    summary.png          one panel per dataset: job time against number of VMs
    summary-scaling.png  job time and parallel efficiency against data size
                         (only when there are at least two datasets)
"""
import argparse
import csv
import statistics
from collections import defaultdict

# Validated categorical palette (fixed order). Each configuration always gets the
# same colour in every chart; plain Python is the grey dashed reference line.
SERIES_COLOURS = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
PYTHON_COLOUR = "#666666"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"


def load(paths):
    rows = []
    for p in paths:
        with open(p, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r.get("status") != "ok":
                    continue
                try:
                    r["seconds"] = float(r["seconds"])
                    r["active_nodes"] = int(r["active_nodes"])
                    r["combiner"] = int(r.get("combiner") or 0)
                    # "data/1gb" (plain Python) and "input/1gb" (HDFS) are the same dataset
                    r["input"] = r["input"].rstrip("/").split("/")[-1]
                except (KeyError, ValueError):
                    continue
                try:
                    r["input_mb"] = float(r.get("input_mb") or 0)
                except ValueError:
                    r["input_mb"] = 0.0
                rows.append(r)
    return rows


def dataset_sizes(rows):
    """Size in MB of each dataset (HDFS size if a Hadoop run logged it)."""
    sizes = defaultdict(list)
    for r in rows:
        if r["input_mb"] > 0:
            sizes[(r["input"], r["active_nodes"] > 0)].append(r["input_mb"])
    out = {}
    for inp in {r["input"] for r in rows}:
        vals = sizes.get((inp, True)) or sizes.get((inp, False)) or [0.0]
        out[inp] = statistics.median(vals)
    return out


def summarise(rows):
    groups = defaultdict(list)
    meta = {}
    sizes = dataset_sizes(rows)
    for r in rows:
        key = (r["input"], r["label"])
        groups[key].append(r["seconds"])
        meta[key] = (r["active_nodes"], r["combiner"])
    out = []
    for (inp, label), secs in groups.items():
        nodes, comb = meta[(inp, label)]
        out.append({
            "input": inp, "input_mb": round(sizes[inp], 1), "label": label, "active_nodes": nodes,
            "combiner": comb, "runs": len(secs), "mean_s": statistics.mean(secs),
            "min_s": min(secs), "max_s": max(secs),
            "stdev_s": statistics.stdev(secs) if len(secs) > 1 else 0.0,
        })
    by_input = defaultdict(list)
    for s in out:
        by_input[s["input"]].append(s)
    for inp, items in by_input.items():
        # speedup against the Hadoop run with the fewest nodes (no combiner)
        hadoop = [s for s in items if s["active_nodes"] > 0 and s["combiner"] == 0]
        base = min(hadoop, key=lambda s: (s["active_nodes"], s["mean_s"])) if hadoop else None
        python = [s for s in items if s["active_nodes"] == 0]
        for s in items:
            # combiner runs change the algorithm, so they are not part of the scaling series
            if base and s["active_nodes"] > 0 and s["combiner"] == 0:
                s["speedup"] = base["mean_s"] / s["mean_s"]
                s["efficiency"] = s["speedup"] / (s["active_nodes"] / base["active_nodes"])
            else:
                s["speedup"] = s["efficiency"] = None
            s["vs_python"] = (python[0]["mean_s"] / s["mean_s"]
                              if python and s["active_nodes"] > 0 else None)
    out.sort(key=lambda s: (s["input_mb"], s["input"], s["active_nodes"], s["combiner"], s["label"]))
    return out


def fmt(x, pattern):
    return "-" if x is None else pattern.format(x)


def series_key(s):
    """Which line a summary row belongs to in the data-size chart."""
    if s["active_nodes"] == 0:
        return (0, 0)
    return (s["active_nodes"], s["combiner"])


def series_name(key):
    nodes, comb = key
    if nodes == 0:
        return "Plain Python"
    name = f"Hadoop, {nodes} VM" + ("" if nodes == 1 else "s")
    return name + (" + combiner" if comb else "")


def style_axes(ax):
    ax.grid(color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#bbbbbb")
    ax.tick_params(colors=TEXT_2, labelsize=8)
    ax.xaxis.label.set_color(TEXT_2)
    ax.yaxis.label.set_color(TEXT_2)
    ax.title.set_color(TEXT)


def plot_per_dataset(plt, stats, out):
    inputs = sorted({s["input"] for s in stats}, key=lambda i: next(s["input_mb"] for s in stats if s["input"] == i))
    ncols = min(3, len(inputs))
    nrows = -(-len(inputs) // ncols)
    fig, axes = plt.subplots(nrows, ncols, figsize=(4.2 * ncols, 3.4 * nrows), squeeze=False)
    for ax in axes.flat[len(inputs):]:
        ax.set_visible(False)
    for ax, inp in zip(axes.flat, inputs):
        pts = sorted((s["active_nodes"], s["mean_s"], s["stdev_s"]) for s in stats
                     if s["input"] == inp and s["active_nodes"] > 0 and s["combiner"] == 0)
        if pts:
            ax.errorbar([p[0] for p in pts], [p[1] for p in pts], yerr=[p[2] for p in pts],
                        marker="o", markersize=5, linewidth=2, capsize=3,
                        color=SERIES_COLOURS[0], label="Hadoop (mean of runs)")
            ax.set_xticks([p[0] for p in pts])
        for s in stats:
            if s["input"] == inp and s["active_nodes"] == 0:
                ax.axhline(s["mean_s"], ls="--", linewidth=1.5, color=PYTHON_COLOUR,
                           label="Plain Python (no Hadoop)")
            if s["input"] == inp and s["combiner"] == 1:
                ax.plot([s["active_nodes"]], [s["mean_s"]], "s", markersize=7,
                        color=SERIES_COLOURS[4], label=series_name(series_key(s)))
        ax.set_title(inp, fontsize=10)
        ax.set_xlabel("VMs running tasks")
        ax.set_ylabel("job time (s)")
        ax.set_ylim(bottom=0)
        style_axes(ax)
        ax.legend(fontsize=7, frameon=False)
    fig.tight_layout()
    fig.savefig(out + ".png", dpi=200)
    print(f"Wrote {out}.png")


def plot_scaling(plt, stats, out):
    sizes = {s["input"]: s["input_mb"] for s in stats if s["input_mb"] > 0}
    if len(sizes) < 2:
        return
    series = defaultdict(list)
    for s in stats:
        if s["input"] in sizes:
            series[series_key(s)].append(s)
    keys = sorted(series, key=lambda k: (k[0] == 0, k[1], k[0]))     # Hadoop by VMs, combiner, Python last
    colour = {}
    slot = 0
    for k in keys:
        if k[0] == 0:
            colour[k] = PYTHON_COLOUR
        else:
            colour[k] = SERIES_COLOURS[min(slot, len(SERIES_COLOURS) - 1)]
            slot += 1

    from matplotlib.ticker import FuncFormatter, LogLocator
    from matplotlib.transforms import ScaledTranslation
    fig, (ax_t, ax_e) = plt.subplots(1, 2, figsize=(11, 4.2))

    # Left: job time against data size (log-log, so equal steps = doubling)
    for k in keys:
        pts = sorted(series[k], key=lambda s: s["input_mb"])
        xs = [s["input_mb"] for s in pts]
        ys = [s["mean_s"] for s in pts]
        ax_t.errorbar(xs, ys, yerr=[s["stdev_s"] for s in pts], color=colour[k],
                      linewidth=2, marker="o", markersize=5, capsize=2,
                      linestyle="--" if k[0] == 0 else "-", label=series_name(k))
    ax_t.set_xscale("log")
    ax_t.set_yscale("log")
    ax_t.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
    ax_t.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ticks = sorted(sizes.items(), key=lambda kv: kv[1])
    ax_t.set_xticks([v for _, v in ticks])
    ax_t.set_xticklabels([n for n, _ in ticks])
    ax_t.minorticks_off()
    ax_t.set_xlabel("dataset (log scale)")
    ax_t.set_ylabel("job time, s (log scale)")
    ax_t.set_title("Job time against data size", fontsize=10, loc="left")
    style_axes(ax_t)
    ax_t.legend(fontsize=7, frameon=False)

    # Right: parallel efficiency against data size, one line per VM count
    eff_keys = [k for k in keys if k[0] > 1 and k[1] == 0]
    end_labels = []
    for k in eff_keys:
        pts = sorted((s for s in series[k] if s["efficiency"] is not None), key=lambda s: s["input_mb"])
        if not pts:
            continue
        xs = [s["input_mb"] for s in pts]
        ys = [100 * s["efficiency"] for s in pts]
        ax_e.plot(xs, ys, color=colour[k], linewidth=2, marker="o", markersize=5, label=series_name(k))
        end_labels.append([ys[-1], xs[-1], ys[-1]])
    # value labels at the line ends, nudged apart so they never overlap
    end_labels.sort()
    for i in range(1, len(end_labels)):
        end_labels[i][0] = max(end_labels[i][0], end_labels[i - 1][0] + 5)
    shift_right = ScaledTranslation(6 / 72, 0, fig.dpi_scale_trans)
    for label_y, x, y in end_labels:
        ax_e.text(x, label_y, f"{y:.0f}%", transform=ax_e.transData + shift_right,
                  va="center", ha="left", fontsize=8, color=TEXT)
    ax_e.axhline(100, color="#bbbbbb", linewidth=1, linestyle=":")
    ax_e.set_xscale("log")
    ax_e.set_xticks([v for _, v in ticks])
    ax_e.set_xticklabels([n for n, _ in ticks])
    ax_e.minorticks_off()
    ax_e.set_ylim(0, 110)
    ax_e.set_xlabel("dataset (log scale)")
    ax_e.set_ylabel("parallel efficiency (%)")
    ax_e.set_title("Parallel efficiency against data size (vs 1 VM)", fontsize=10, loc="left")
    style_axes(ax_e)
    if eff_keys:
        ax_e.legend(fontsize=7, frameon=False, loc="lower right")

    fig.tight_layout()
    fig.savefig(out + "-scaling.png", dpi=200)
    print(f"Wrote {out}-scaling.png")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv", nargs="+", help="one or more results CSV files")
    ap.add_argument("--out", default="summary", help="output name (default: summary)")
    args = ap.parse_args()

    stats = summarise(load(args.csv))
    if not stats:
        raise SystemExit("No successful runs found in " + ", ".join(args.csv))

    cols = ["input", "input_mb", "label", "active_nodes", "combiner", "runs",
            "mean_s", "stdev_s", "min_s", "max_s", "speedup", "efficiency", "vs_python"]
    with open(args.out + ".csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for s in stats:
            w.writerow({k: (round(v, 3) if isinstance(v, float) else v) for k, v in s.items() if k in cols})

    print(f"{'input':<10}{'label':<24}{'VMs':>4}{'runs':>5}{'mean s':>9}{'stdev':>8}"
          f"{'speedup':>9}{'eff.':>7}{'vs py':>8}")
    for s in stats:
        print(f"{s['input']:<10}{s['label']:<24}{s['active_nodes']:>4}{s['runs']:>5}"
              f"{s['mean_s']:>9.1f}{s['stdev_s']:>8.1f}{fmt(s['speedup'], '{:.2f}x'):>9}"
              f"{fmt(s['efficiency'], '{:.0%}'):>7}{fmt(s['vs_python'], '{:.2f}x'):>8}")
    print(f"\nWrote {args.out}.csv")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("(matplotlib not installed - skipped the charts)")
        return
    plot_per_dataset(plt, stats, args.out)
    plot_scaling(plt, stats, args.out)


if __name__ == "__main__":
    main()
