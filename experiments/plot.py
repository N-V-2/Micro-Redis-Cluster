"""Draw the experiment plots into experiments/plots/.

Reads the summaries in experiments/results/ and, for the latency timeline,
the per-request files in run/experiments/. Plots whose inputs are missing are
skipped with a note.
"""

import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

EXP = Path(__file__).resolve().parent
ROOT = EXP.parent
RESULTS = EXP / "results"
RAW = ROOT / "run" / "experiments"
PLOTS = EXP / "plots"

MOVING = "#d9480f"
STAYING = "#1c7ed6"
GREY = "#868e96"


def rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(line for line in f if not line.startswith("#")))


def save(fig, name):
    PLOTS.mkdir(exist_ok=True)
    fig.tight_layout()
    fig.savefig(PLOTS / name, dpi=130)
    plt.close(fig)
    print(f"wrote experiments/plots/{name}")


def balance():
    data = rows(RESULTS / "balance.csv")
    fig, ax = plt.subplots(figsize=(6, 3.8))
    for n, color in (("3", STAYING), ("10", MOVING)):
        sel = [r for r in data if r["nodes"] == n]
        v = [int(r["vnodes"]) for r in sel]
        ax.plot(v, [float(r["max_over_avg_mean"]) for r in sel], "o-", color=color,
                label=f"{n} nodes, mean of {sel[0]['trials']} address sets")
        ax.plot(v, [float(r["max_over_avg_worst"]) for r in sel], "x--", color=color,
                alpha=0.6, label=f"{n} nodes, worst address set")
    ax.axhline(1.0, color=GREY, lw=0.8)
    ax.set_xscale("log")
    ax.set_xlabel("virtual nodes per node")
    ax.set_ylabel("keys on fullest node / average")
    ax.set_title("Balance: 200,000 keys")
    ax.legend(fontsize=8)
    save(fig, "balance.png")


def movement():
    data = [r for r in rows(RESULTS / "movement.csv") if r["vnodes"] == "100"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), sharey=True)
    for ax, change in zip(axes, ("add", "remove")):
        sel = [r for r in data if r["change"] == change]
        x = [int(r["nodes_before"]) for r in sel]
        ax.plot(x, [float(r["mod_n"]) for r in sel], "s-", color=GREY, label="hash mod N")
        ax.plot(x, [float(r["ideal"]) for r in sel], "--", color="black",
                label="ideal (only the changed node's share)")
        ax.plot(x, [float(r["ring_mean"]) for r in sel], "o-", color=MOVING,
                label="ring, 100 vnodes (mean)")
        ax.fill_between(x, [float(r["ring_min"]) for r in sel],
                        [float(r["ring_max"]) for r in sel], color=MOVING, alpha=0.2,
                        label="ring, min to max over address sets")
        ax.set_xlabel("nodes before the change")
        ax.set_title("add a node: N → N+1" if change == "add"
                     else "remove a node: N → N−1")
        ax.set_ylim(0, 1)
    axes[0].set_ylabel("fraction of keys that move")
    axes[0].legend(fontsize=8)
    save(fig, "movement.png")


def migration_sizes():
    sizes = sorted(int(p.stem.split("-")[1]) for p in RESULTS.glob("migration-*.csv"))
    return [s for s in sizes if (RAW / f"migration-{s}.csv").exists()]


def change_window(keys):
    with open(RESULTS / f"migration-{keys}.csv") as f:
        meta = f.readline().lstrip("# ").strip()
    kv = dict(item.split("=") for item in meta.split(","))
    return float(kv["change_start_ms"]), float(kv["change_end_ms"])


def migration_timeline():
    sizes = migration_sizes()
    if not sizes:
        print("no migration data in run/experiments/, skipping the latency timeline")
        return
    fig, axes = plt.subplots(len(sizes), 1, figsize=(8, 2.6 * len(sizes)), squeeze=False)
    for ax, keys in zip(axes[:, 0], sizes):
        start, end = change_window(keys)
        lo, hi = start - 150, end + 150
        pts = {True: ([], []), False: ([], [])}
        with open(RAW / f"migration-{keys}.csv", newline="") as f:
            for r in csv.DictReader(f):
                t = int(r["start_us"]) / 1000
                if lo <= t <= hi:
                    xs, ys = pts[r["moving"] == "1"]
                    xs.append(t - start)
                    ys.append(int(r["latency_us"]) / 1000)
        ax.axvspan(0, end - start, color=GREY, alpha=0.15, label="add-node running")
        for moving, color, label in ((False, STAYING, "keys not moving"),
                                     (True, MOVING, "keys moving")):
            ax.scatter(*pts[moving], s=2, color=color, label=label, rasterized=True)
        ax.set_yscale("log")
        ax.set_xlim(lo - start, hi - start)
        ax.set_ylabel("latency (ms)")
        ax.set_title(f"{keys:,} keys; add-node took {end - start:.0f} ms", fontsize=10)
    axes[-1, 0].set_xlabel("request start, ms after add-node was sent")
    axes[0, 0].legend(fontsize=8, markerscale=4, loc="upper right")
    save(fig, "migration-latency.png")


def migration_summary():
    """One bar per key class and data size: p99 while add-node runs."""
    sizes = sorted(int(p.stem.split("-")[1]) for p in RESULTS.glob("migration-*.csv"))
    if not sizes:
        print("no results/migration-*.csv, skipping the latency summary")
        return
    p99 = defaultdict(dict)
    normal = []
    for keys in sizes:
        for r in rows(RESULTS / f"migration-{keys}.csv"):
            if r["window"] == "during":
                p99[r["keys"]][keys] = float(r["p99_corrected_ms"])
            elif r["window"] == "before":
                normal.append(float(r["p99_corrected_ms"]))
    fig, ax = plt.subplots(figsize=(7, 4))
    width = 0.38
    for k, (cls, color, label) in enumerate((("moving", MOVING, "keys being moved"),
                                             ("not_moving", STAYING, "all other keys"))):
        xs = [i + (k - 0.5) * width for i in range(len(sizes))]
        vals = [p99[cls][s] for s in sizes]
        ax.bar(xs, vals, width * 0.94, color=color, label=label)
        for x, v in zip(xs, vals):
            ax.annotate(f"{v:.2g} ms" if v < 100 else f"{v:.0f} ms", (x, v), xytext=(0, 3), textcoords="offset points",
                        ha="center", fontsize=9)
    base = statistics.median(normal)
    ax.axhline(base, color=GREY, lw=1, ls="--", label=f"normal p99 ({base:.2f} ms)")
    ax.set_yscale("log")
    ticks = [0.3, 1, 10, 100, 1000]
    ax.set_yticks(ticks, [f"{t:g}" for t in ticks])
    ax.minorticks_off()
    ax.set_ylim(0.2, max(p99["moving"].values()) * 3)
    ax.set_xticks(range(len(sizes)), [f"{s:,} keys" for s in sizes])
    ax.set_ylabel("ms (log scale)")
    ax.set_title("p99 latency while a fourth node is added")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(frameon=False, loc="upper left")
    save(fig, "migration-summary.png")


def router_overhead():
    path = RESULTS / "router-overhead.csv"
    if not path.exists():
        print("no results/router-overhead.csv, skipping")
        return
    data = rows(path)
    targets = list(dict.fromkeys(r["target"] for r in data))
    med = defaultdict(dict)
    for (t, c, test) in {(r["target"], r["clients"], r["test"]) for r in data}:
        sel = [r for r in data if (r["target"], r["clients"], r["test"]) == (t, c, test)]
        med[(c, test)][t] = (statistics.median(float(r["rps"]) for r in sel),
                             statistics.median(float(r["p50_ms"]) for r in sel))
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    width = 0.38
    for ax, clients, idx, ylabel in ((axes[0], "50", 0, "requests/s (50 clients)"),
                                     (axes[1], "1", 1, "p50 latency, ms (1 client)")):
        for k, (test, color) in enumerate((("SET", STAYING), ("GET", MOVING))):
            vals = [med[(clients, test)].get(t, (0, 0))[idx] for t in targets]
            xs = [i + (k - 0.5) * width for i in range(len(targets))]
            ax.bar(xs, vals, width, color=color, label=test)
        ax.set_xticks(range(len(targets)), targets, fontsize=8)
        ax.set_ylabel(ylabel)
    axes[0].legend(fontsize=8)
    fig.suptitle("Router overhead (redis-benchmark, median of runs)", fontsize=11)
    save(fig, "router-overhead.png")


def main():
    for plot in (balance, movement, migration_timeline, migration_summary, router_overhead):
        try:
            plot()
        except FileNotFoundError as e:
            print(f"{plot.__name__}: missing {e.filename}, skipping", file=sys.stderr)


if __name__ == "__main__":
    main()
