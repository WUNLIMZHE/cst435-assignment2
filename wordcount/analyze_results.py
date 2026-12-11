#!/usr/bin/env python3
"""Turn results.csv into the numbers and chart for the report.

For every (label, input) it averages the successful runs and works out
    speedup    = time on the baseline (fewest VMs) / time on this configuration
    efficiency = speedup / (VMs here / VMs in the baseline)

Usage (in the folder that has the CSV):
    python3 analyze_results.py results-gcp.csv
    python3 analyze_results.py results-gcp.csv results-laptop.csv --out summary

Writes summary.csv (always) and summary.png (if matplotlib is installed:
    Cloud Shell / laptop:  pip install matplotlib   or   sudo apt install python3-matplotlib).
"""
import argparse
import csv
import statistics
from collections import defaultdict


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
                rows.append(r)
    return rows


def summarise(rows):
    groups = defaultdict(list)
    meta = {}
    for r in rows:
        key = (r["input"], r["label"])
        groups[key].append(r["seconds"])
        meta[key] = (r["active_nodes"], r["combiner"], r.get("input_mb", ""))
    out = []
    for (inp, label), secs in groups.items():
        nodes, comb, mb = meta[(inp, label)]
        out.append({
            "input": inp, "input_mb": mb, "label": label, "active_nodes": nodes,
            "combiner": comb, "runs": len(secs), "mean_s": statistics.mean(secs),
            "min_s": min(secs), "max_s": max(secs),
            "stdev_s": statistics.stdev(secs) if len(secs) > 1 else 0.0,
        })
    # speedup per input, against the Hadoop run with the fewest nodes (no combiner)
    by_input = defaultdict(list)
    for s in out:
        by_input[s["input"]].append(s)
    for inp, items in by_input.items():
        hadoop = [s for s in items if s["active_nodes"] > 0 and s["combiner"] == 0]
        base = min(hadoop, key=lambda s: (s["active_nodes"], s["mean_s"])) if hadoop else None
        for s in items:
            # combiner runs change the algorithm, so they are not part of the scaling series
            if base and s["active_nodes"] > 0 and s["combiner"] == 0:
                s["speedup"] = base["mean_s"] / s["mean_s"]
                s["efficiency"] = s["speedup"] / (s["active_nodes"] / base["active_nodes"])
            else:
                s["speedup"] = s["efficiency"] = None
    out.sort(key=lambda s: (s["input"], s["active_nodes"], s["combiner"], s["label"]))
    return out


def fmt(x, pattern):
    return "-" if x is None else pattern.format(x)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv", nargs="+", help="one or more results CSV files")
    ap.add_argument("--out", default="summary", help="output name (default: summary)")
    args = ap.parse_args()

    stats = summarise(load(args.csv))
    if not stats:
        raise SystemExit("No successful runs found in " + ", ".join(args.csv))

    cols = ["input", "input_mb", "label", "active_nodes", "combiner", "runs",
            "mean_s", "stdev_s", "min_s", "max_s", "speedup", "efficiency"]
    with open(args.out + ".csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for s in stats:
            w.writerow({k: (round(v, 3) if isinstance(v, float) else v) for k, v in s.items() if k in cols})

    print(f"{'input':<14}{'label':<22}{'VMs':>4}{'runs':>5}{'mean s':>9}{'stdev':>8}{'speedup':>9}{'eff.':>7}")
    for s in stats:
        print(f"{s['input']:<14}{s['label']:<22}{s['active_nodes']:>4}{s['runs']:>5}"
              f"{s['mean_s']:>9.1f}{s['stdev_s']:>8.1f}{fmt(s['speedup'], '{:.2f}x'):>9}"
              f"{fmt(s['efficiency'], '{:.0%}'):>7}")
    print(f"\nWrote {args.out}.csv")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("(matplotlib not installed - skipped the chart)")
        return

    inputs = sorted({s["input"] for s in stats})
    fig, axes = plt.subplots(1, len(inputs), figsize=(4.2 * len(inputs), 3.4), squeeze=False)
    for ax, inp in zip(axes[0], inputs):
        pts = sorted((s["active_nodes"], s["mean_s"], s["stdev_s"]) for s in stats
                     if s["input"] == inp and s["active_nodes"] > 0 and s["combiner"] == 0)
        if pts:
            ax.errorbar([p[0] for p in pts], [p[1] for p in pts], yerr=[p[2] for p in pts],
                        marker="o", capsize=3, label="Hadoop (mean of runs)")
            ax.set_xticks([p[0] for p in pts])
        for s in stats:
            if s["input"] == inp and s["active_nodes"] == 0:
                ax.axhline(s["mean_s"], ls="--", color="grey", label=f"{s['label']} (no Hadoop)")
            if s["input"] == inp and s["combiner"] == 1:
                ax.plot([s["active_nodes"]], [s["mean_s"]], "s", color="tab:green", label=f"{s['label']}")
        ax.set_title(inp)
        ax.set_xlabel("VMs running tasks")
        ax.set_ylabel("job time (s)")
        ax.set_ylim(bottom=0)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(args.out + ".png", dpi=200)
    print(f"Wrote {args.out}.png")


if __name__ == "__main__":
    main()
