#!/usr/bin/env python3
"""Figures and tables for the report, from experiments/results/*.csv.

    python3 analysis/plot_experiments.py [RESULTS_DIR] [OUT_DIR]

RESULTS_DIR defaults to experiments/results, OUT_DIR to docs/figures.
Writes, for whichever experiments have results:

    OUT_DIR/results.md                  a table per experiment (Markdown, for the report)
    OUT_DIR/crash_recovery.png          time to serve again after a crash, against the
                                        data written before it
    OUT_DIR/ack_levels_throughput.png   records/s against batch size, per acks level
    OUT_DIR/ack_levels_latency.png      p50 and p99 batch latency, same layout
    OUT_DIR/failover.png                failover times against the session timeout

The tables need only Python; the figures need matplotlib. If it is missing
(pip install --user matplotlib), the tables are still written.
"""

import csv
import os
import statistics
import sys

RESULTS = sys.argv[1] if len(sys.argv) > 1 else "experiments/results"
OUT = sys.argv[2] if len(sys.argv) > 2 else "docs/figures"

# Categorical slots 1-3 of the reference palette (validated all-pairs), with
# a marker per series as well, so identity never rests on color alone.
SERIES = {"0": ("#257de0", "o"), "1": ("#f47230", "s"), "all": ("#00b894", "^")}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"


def read(name):
    path = os.path.join(RESULTS, name + ".csv")
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def num(x):
    return float(x) if x not in ("", None) else None


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def fmt(x, digits=0):
    return "-" if x is None else f"{x:,.{digits}f}"


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join("---:" for _ in header) + "|"]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


# --- Tables ----------------------------------------------------------------------

def e1_table(rows):
    plain = [r for r in rows if r["torn_bytes"] == "0"]
    torn = [r for r in rows if r["torn_bytes"] != "0"]
    ok = [r for r in rows if r["lost"] == r["moved"] == r["out_of_order"] == "0"]
    exact = [r for r in torn if r["bytes_removed"] == r["torn_bytes"]]
    body = table(
        ["trials", "kill -9 only", "+ torn write", "acked records (total)", "lost", "torn writes cut exactly",
         "serving again, median ms", "longest batch wait, max ms", "failed batches"],
        [[len(rows), len(plain), len(torn), fmt(sum(int(r["acked"] or 0) for r in rows)),
          sum(int(r["lost"] or 0) for r in rows), f"{len(exact)} of {len(torn)}",
          fmt(med(num(r["serving_again_ms"]) for r in rows)),
          fmt(max((num(r["longest_wait_ms"]) or 0) for r in rows)),
          sum(int(r["failed_batches"] or 0) for r in rows)]])
    verdict = ("every acknowledged record survived every crash"
               if len(ok) == len(rows) else f"FAILED in {len(rows) - len(ok)} trials")
    return f"### E1: crash recovery\n\n{body}\n\nVerdict: {verdict}.\n"


def e3a_rows(rows):
    out = []
    for acks in ("0", "1", "all"):
        for batch in sorted({int(r["batch"]) for r in rows}):
            rs = [r for r in rows if r["acks"] == acks and int(r["batch"]) == batch]
            if rs:
                out.append((acks, batch, rs))
    return out


def e3a_table(rows):
    body = table(["acks", "batch", "runs", "records/s (median)", "MB/s", "p50 ms", "p99 ms", "errors"],
                 [[acks, batch, len(rs), fmt(med(num(r["records_per_s"]) for r in rs)),
                   fmt(med(num(r["mb_per_s"]) for r in rs), 2), fmt(med(num(r["p50_ms"]) for r in rs), 2),
                   fmt(med(num(r["p99_ms"]) for r in rs), 2), sum(int(r["errors"] or 0) for r in rs)]
                  for acks, batch, rs in e3a_rows(rows)])
    return f"### E3a: throughput and latency by acks level and batch size\n\n{body}\n"


def e3b_table(rows):
    out = []
    for acks in ("1", "all"):
        rs = [r for r in rows if r["acks"] == acks]
        if not rs:
            continue
        out.append([acks, len(rs), sum(int(r["kills"] or 0) for r in rs),
                    fmt(sum(int(r["acked"] or 0) for r in rs)),
                    sum(int(r["lost"] or 0) for r in rs),
                    " / ".join(r["lost"] for r in rs),
                    sum(int(r["duplicates"] or 0) for r in rs),
                    fmt(med(num(r["records_per_s"]) for r in rs))])
    body = table(["acks", "runs", "leader kills", "acked records", "lost (total)", "lost per run",
                  "duplicates", "records/s (median)"], out)
    return f"### E3b: acknowledged records lost to leader kills\n\n{body}\n"


def e4_table(rows, checks):
    out = []
    for s in sorted({int(r["session_ms"]) for r in rows}):
        rs = [r for r in rows if int(r["session_ms"]) == s]
        cs = [c for c in (checks or []) if int(c["session_ms"]) == s]
        lost = sum(int(c["lost"] or 0) for c in cs) if cs else "-"
        out.append([fmt(s), len(rs), fmt(med(num(r["declared_dead_ms"]) for r in rs)),
                    fmt(med(num(r["serving_ms"]) for r in rs)),
                    fmt(med(num(r["writes_back_ms"]) for r in rs)),
                    fmt(max((num(r["longest_wait_isr_ms"]) or 0) for r in rs)),
                    sum(int(r["failed_batches"] or 0) for r in rs), lost])
    body = table(["session timeout ms", "kills", "declared dead (median ms)", "new leader serving (median ms)",
                  "writes back (median ms)", "longest batch wait (max ms)", "failed batches", "lost"], out)
    return f"### E4: failover time against the session timeout\n\n{body}\n"


# --- Figures ---------------------------------------------------------------------

def style(ax, plt):
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def per_acks(rows, column):
    """{acks: (batches, medians, lows, highs)} over the repetitions."""
    out = {}
    for acks, batch, rs in e3a_rows(rows):
        vals = [v for v in (num(r[column]) for r in rs) if v is not None]
        if not vals:
            continue
        b, m, lo, hi = out.setdefault(acks, ([], [], [], []))
        b.append(batch)
        m.append(statistics.median(vals))
        lo.append(min(vals))
        hi.append(max(vals))
    return out


def log_axis(ax, plt, tick_fmt):
    """Log y axis labelled at 1, 2 and 5 of each decade, in plain numbers."""
    from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter, NullLocator
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: tick_fmt(v)))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_minor_formatter(NullFormatter())


def line_panel(ax, plt, series, ylabel, label_fmt, tick_fmt):
    ends = []
    for acks, (b, m, lo, hi) in series.items():
        color, marker = SERIES[acks]
        x = [str(v) for v in b]
        ax.plot(x, m, color=color, linewidth=2, marker=marker, markersize=8,
                markeredgecolor="white", markeredgewidth=2, label=f"acks={acks}", zorder=3)
        ax.vlines(x, lo, hi, color=color, linewidth=2, alpha=0.5, zorder=2)
        ends.append((m[-1], x[-1], f"acks={acks}  {label_fmt(m[-1])}"))
    # Direct labels at the lines' ends, in the text ink, spread apart where
    # two lines end close together (within ~20% on the log scale).
    ends.sort()
    offsets, last = [], None
    for value, _, _ in ends:
        close = last is not None and value / last < 1.2
        offsets.append(offsets[-1] + 11 if close else 0)
        last = value
    for (value, x, text), dy in zip(ends, offsets):
        ax.annotate(text, (x, value), xytext=(10, dy), textcoords="offset points",
                    va="center", fontsize=9, color=INK)
    log_axis(ax, plt, tick_fmt)
    ax.set_xlabel("records per produce request (batch size)", color=INK2, fontsize=9)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)
    ax.margins(x=0.25)


def plot_crash(rows, plt):
    pts = [(num(r["kill_at_s"]), num(r["serving_again_ms"]), r["torn_bytes"] != "0") for r in rows]
    pts = [p for p in pts if p[0] is not None and p[1] is not None]
    if len(pts) < 2:
        return
    fig, ax = plt.subplots(figsize=(7, 4.2), dpi=150)
    style(ax, plt)
    for torn, label, (color, marker) in [(False, "kill -9 only", SERIES["0"]),
                                         (True, "kill -9 + simulated torn write", SERIES["1"])]:
        xs = [x for x, _, t in pts if t == torn]
        ys = [y for _, y, t in pts if t == torn]
        ax.scatter(xs, ys, s=64, color=color, marker=marker, edgecolors="white", linewidths=1.5,
                   label=label, zorder=3)
    # Least-squares line over every trial.
    xs, ys = [p[0] for p in pts], [p[1] for p in pts]
    mx, my = statistics.mean(xs), statistics.mean(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    if sxx > 0:
        slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
        icpt = my - slope * mx
        syy = sum((y - my) ** 2 for y in ys)
        r = slope * (sxx / syy) ** 0.5 if syy > 0 else 0
        lo, hi = min(xs), max(xs)
        ax.plot([lo, hi], [icpt + slope * lo, icpt + slope * hi], color=INK2, linewidth=1,
                linestyle="--", zorder=2)
        ax.annotate(f"{icpt:.0f} ms + {slope:.0f} ms per second of load (r = {r:.2f})",
                    (hi, icpt + slope * hi), xytext=(-4, 10), textcoords="offset points",
                    ha="right", fontsize=8.5, color=INK2)
    ax.set_ylim(bottom=0)
    ax.set_xlabel("seconds of load before the kill (how much log there was to recover)", color=INK2,
                  fontsize=9)
    ax.set_ylabel("kill to leading again, ms", color=INK2, fontsize=9)
    ax.set_title("Crash recovery: restart, log scan, re-register", loc="left", color=INK, fontsize=11)
    ax.legend(frameon=False, fontsize=9, loc="upper left", labelcolor=INK)
    fig.text(0.01, 0.01, "One broker, acks=all load from 4 threads; one dot per trial. Recovery scans "
             "each partition's newest segment.", fontsize=7.5, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(os.path.join(OUT, "crash_recovery.png"))
    plt.close(fig)


def plot_e3(rows, plt):
    fig, ax = plt.subplots(figsize=(7, 4.2), dpi=150)
    style(ax, plt)
    line_panel(ax, plt, per_acks(rows, "records_per_s"), "records/s (log scale)", lambda v: f"{v:,.0f}/s",
               lambda v: f"{v / 1000:g}k" if v >= 1000 else f"{v:g}")
    ax.set_title("Throughput by acknowledgement level", loc="left", color=INK, fontsize=11)
    ax.legend(frameon=False, fontsize=9, loc="upper left", labelcolor=INK)
    fig.text(0.01, 0.01, "3 brokers, replication factor 3, 4 producer threads, 100-byte records. "
             "Line: median of runs; bar: min to max.", fontsize=7.5, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(os.path.join(OUT, "ack_levels_throughput.png"))
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.2), dpi=150, sharey=True)
    for i, (ax, (col, name)) in enumerate(zip(axes, [("p50_ms", "median (p50)"), ("p99_ms", "p99")])):
        style(ax, plt)
        line_panel(ax, plt, per_acks(rows, col), "batch latency, ms (log scale)" if i == 0 else "",
                   lambda v: f"{v:.2f} ms", lambda v: f"{v:g}")
        ax.set_title(f"Batch latency, {name}", loc="left", color=INK, fontsize=11)
    axes[0].legend(frameon=False, fontsize=9, loc="upper left", labelcolor=INK)
    fig.text(0.01, 0.01, "Send to acknowledgement (acks=0: to the send). Line: median of runs; bar: min to max.",
             fontsize=7.5, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(os.path.join(OUT, "ack_levels_latency.png"))
    plt.close(fig)


def plot_e4(rows, plt):
    fig, ax = plt.subplots(figsize=(7, 4.6), dpi=150)
    style(ax, plt)
    sessions = sorted({int(r["session_ms"]) for r in rows})
    # The session timeout itself, as a reference.
    ax.plot(sessions, sessions, color=INK2, linewidth=1, linestyle="--", zorder=1)
    ax.annotate("session timeout", (sessions[-1], sessions[-1]), xytext=(6, -12), textcoords="offset points",
                fontsize=8.5, color=INK2)
    for col, label, (color, marker), dx in [("declared_dead_ms", "declared dead", SERIES["0"], -60),
                                             ("writes_back_ms", "writes acknowledged again", SERIES["1"], 60)]:
        xs, ys, mx, my = [], [], [], []
        for s in sessions:
            vals = [v for v in (num(r[col]) for r in rows if int(r["session_ms"]) == s) if v is not None]
            xs += [s + dx] * len(vals)
            ys += vals
            if vals:
                mx.append(s + dx)
                my.append(statistics.median(vals))
        ax.scatter(xs, ys, s=22, color=color, alpha=0.45, marker=marker, linewidths=0, zorder=2)
        ax.plot(mx, my, color=color, linewidth=2, marker=marker, markersize=8, markeredgecolor="white",
                markeredgewidth=2, label=f"{label} (median; dots: each kill)", zorder=3)
    ax.set_xticks(sessions)
    ax.set_xticklabels([f"{s:,}" for s in sessions])
    ax.set_xlabel("session_ms: controller's session timeout (heartbeats every 250 ms)", color=INK2, fontsize=9)
    ax.set_ylabel("ms after kill -9 of the leader", color=INK2, fontsize=9)
    ax.set_ylim(bottom=0)
    ax.set_title("Leader failover time against the session timeout", loc="left", color=INK, fontsize=11)
    ax.legend(frameon=False, fontsize=9, loc="upper left", labelcolor=INK)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "failover.png"))
    plt.close(fig)


def main():
    os.makedirs(OUT, exist_ok=True)
    e1, e3a, e3b = read("crash"), read("ack_levels_throughput"), read("ack_levels_durability")
    e4, e4c = read("failover"), read("failover_checks")
    parts = []
    if e1:
        parts.append(e1_table(e1))
    if e3a:
        parts.append(e3a_table(e3a))
    if e3b:
        parts.append(e3b_table(e3b))
    if e4:
        parts.append(e4_table(e4, e4c))
    if not parts:
        sys.exit(f"no results in {RESULTS}")
    md = os.path.join(OUT, "results.md")
    with open(md, "w") as f:
        f.write("\n".join(parts))
    print("\n".join(parts))
    print(f"tables: {md}")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed: no figures (pip install --user matplotlib, "
              "or run this on another machine with the results directory)")
        return
    plt.rcParams["font.family"] = "DejaVu Sans"
    if e1:
        plot_crash(e1, plt)
    if e3a:
        plot_e3(e3a, plt)
    if e4:
        plot_e4(e4, plt)
    print(f"figures: {OUT}/")


if __name__ == "__main__":
    main()
