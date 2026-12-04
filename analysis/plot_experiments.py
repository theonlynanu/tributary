#!/usr/bin/env python3
"""Figures and tables for the report, from experiments/results/*.csv.

    python3 analysis/plot_experiments.py [RESULTS_DIR] [OUT_DIR]

RESULTS_DIR defaults to experiments/results, OUT_DIR to docs/figures.
Writes, for whichever experiments have results:

    OUT_DIR/results.md                  a table per experiment (Markdown, for the report)
    OUT_DIR/crash_recovery.png          time to serve again after a crash, against the
                                        log recovery had to scan, per batch size
    OUT_DIR/ack_levels_throughput.png   records/s against batch size, per acks level,
                                        with fsync on and off
    OUT_DIR/ack_levels_latency.png      p50 and p99 batch latency, same layout
    OUT_DIR/partitions.png              records/s against the partition count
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

# Categorical slots 1-3 of the reference palette (validated all-pairs), each
# with its own marker as well, so identity never rests on color alone.
SLOTS = [("#257de0", "o"), ("#f47230", "s"), ("#00b894", "^")]
ACKS_STYLE = {"0": SLOTS[0], "1": SLOTS[1], "all": SLOTS[2]}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
FSYNC_NAME = {"true": "fsync every append", "false": "no fsync (page cache)"}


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


def total(rows, col):
    return sum(int(r[col] or 0) for r in rows)


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join("---:" for _ in header) + "|"]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def fit(xs, ys):
    """Least squares y = a + b x, and r; None if x doesn't vary."""
    mx, my = statistics.mean(xs), statistics.mean(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx == 0:
        return None
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    return my - b * mx, b, (b * (sxx / syy) ** 0.5 if syy > 0 else 0.0)


# --- Tables ----------------------------------------------------------------------

def crash_batches(rows):
    # Results from before batch sizes were varied have no batch column: 10.
    return sorted({int(r.get("batch") or 10) for r in rows})


def crash_table(rows):
    out = []
    for batch in crash_batches(rows) + ["all"]:
        rs = rows if batch == "all" else [r for r in rows if int(r.get("batch") or 10) == batch]
        torn = [r for r in rs if r["torn_bytes"] != "0"]
        exact = [r for r in torn if r["bytes_removed"] == r["torn_bytes"]]
        scan = med(num(r.get("scan_bytes")) for r in rs)
        out.append([batch, len(rs), len(torn), fmt(total(rs, "acked")), total(rs, "lost"),
                    total(rs, "moved") + total(rs, "out_of_order"), f"{len(exact)} of {len(torn)}",
                    fmt(scan / 1e6, 1) if scan is not None else "-",
                    fmt(med(num(r["serving_again_ms"]) for r in rs)),
                    fmt(max((num(r["longest_wait_ms"]) or 0) for r in rs)), total(rs, "failed_batches")])
    ok = all(r["lost"] == r["moved"] == r["out_of_order"] == "0" for r in rows)
    body = table(["batch", "trials", "with torn write", "acked records", "lost", "moved or out of order",
                  "torn writes cut exactly", "log scanned, median MB", "serving again, median ms",
                  "longest batch wait, max ms", "failed batches"], out)
    verdict = "every acknowledged record survived every crash" if ok else "SOME TRIALS LOST OR REORDERED RECORDS"
    return f"### Crash recovery\n\n{body}\n\nVerdict: {verdict}.\n"


def fsyncs(rows):
    # Results from before fsync was varied have no fsync column: it was on.
    return [f for f in ("true", "false") if any((r.get("fsync") or "true") == f for r in rows)]


def ack_cells(rows, fsync):
    out = []
    for acks in ("0", "1", "all"):
        for batch in sorted({int(r["batch"]) for r in rows}):
            rs = [r for r in rows if (r.get("fsync") or "true") == fsync and r["acks"] == acks
                  and int(r["batch"]) == batch]
            if rs:
                out.append((acks, batch, rs))
    return out


def throughput_table(rows):
    out = []
    for fsync in fsyncs(rows):
        for acks, batch, rs in ack_cells(rows, fsync):
            out.append([fsync, acks, batch, len(rs), fmt(med(num(r["records_per_s"]) for r in rs)),
                        fmt(med(num(r["mb_per_s"]) for r in rs), 2), fmt(med(num(r["p50_ms"]) for r in rs), 2),
                        fmt(med(num(r["p99_ms"]) for r in rs), 2), total(rs, "errors")])
    body = table(["fsync every append", "acks", "batch", "runs", "records/s (median)", "MB/s", "p50 ms",
                  "p99 ms", "errors"], out)
    return f"### Acknowledgement levels: throughput and latency\n\n{body}\n"


def durability_table(rows):
    out = []
    for acks in ("1", "all"):
        rs = [r for r in rows if r["acks"] == acks]
        if rs:
            out.append([acks, len(rs), total(rs, "kills"), fmt(total(rs, "acked")), total(rs, "lost"),
                        " / ".join(r["lost"] for r in rs), total(rs, "duplicates"),
                        fmt(med(num(r["records_per_s"]) for r in rs))])
    body = table(["acks", "runs", "leader kills", "acked records", "lost (total)", "lost per run",
                  "duplicates", "records/s (median)"], out)
    return f"### Acknowledgement levels: acknowledged records lost to leader kills\n\n{body}\n"


def partitions_table(rows):
    out = []
    for p in sorted({int(r["partitions"]) for r in rows}):
        rs = [r for r in rows if int(r["partitions"]) == p]
        spreads = [num(r["max_partition_records"]) / num(r["min_partition_records"]) for r in rs
                   if num(r["min_partition_records"])]
        out.append([p, len(rs), fmt(med(num(r["records_per_s"]) for r in rs)),
                    fmt(med(num(r["p50_ms"]) for r in rs), 2), fmt(med(num(r["p99_ms"]) for r in rs), 2),
                    total(rs, "out_of_order"), total(rs, "lost"),
                    f"{max(spreads):.3f}" if spreads else "-"])
    body = table(["partitions", "runs", "records/s (median)", "p50 ms", "p99 ms", "out of order", "lost",
                  "largest / smallest partition (worst run)"], out)
    return f"### Partitions: throughput and order\n\n{body}\n"


def failover_table(rows, checks):
    out = []
    for s in sorted({int(r["session_ms"]) for r in rows}):
        rs = [r for r in rows if int(r["session_ms"]) == s]
        cs = [c for c in (checks or []) if int(c["session_ms"]) == s]
        lost = total(cs, "lost") if cs else "-"
        out.append([fmt(s), len(rs), fmt(med(num(r["declared_dead_ms"]) for r in rs)),
                    fmt(med(num(r["serving_ms"]) for r in rs)),
                    fmt(med(num(r["writes_back_ms"]) for r in rs)),
                    fmt(max((num(r["longest_wait_isr_ms"]) or 0) for r in rs)),
                    total(rs, "failed_batches"), lost])
    body = table(["session timeout ms", "kills", "declared dead (median ms)", "new leader serving (median ms)",
                  "writes back (median ms)", "longest batch wait (max ms)", "failed batches", "lost"], out)
    return f"### Failover time against the session timeout\n\n{body}\n"


# --- Figures ---------------------------------------------------------------------

def style(ax):
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def footnote(fig, text):
    fig.text(0.01, 0.01, text, fontsize=7.5, color=INK2)


def save(fig, name):
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(os.path.join(OUT, name))


def log_axis(ax, tick_fmt):
    """Log y axis labelled at 1, 2 and 5 of each decade, in plain numbers."""
    from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter, NullLocator
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: tick_fmt(v)))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_minor_formatter(NullFormatter())


def per_acks(rows, fsync, column):
    """{acks: (batches, medians, lows, highs)} over the repetitions."""
    out = {}
    for acks, batch, rs in ack_cells(rows, fsync):
        vals = [num(r[column]) for r in rs if num(r[column]) is not None]
        if not vals:
            continue
        b, m, lo, hi = out.setdefault(acks, ([], [], [], []))
        b.append(batch)
        m.append(statistics.median(vals))
        lo.append(min(vals))
        hi.append(max(vals))
    return out


def end_labels(ax, ends):
    """Direct labels at the lines' ends, in the text ink, spread apart where
    two lines end close together (within ~35% on a log scale)."""
    ends.sort()
    offsets, last = [], None
    for value, _, _ in ends:
        close = last is not None and value / last < 1.35
        offsets.append(offsets[-1] + 11 if close else 0)
        last = value
    for (value, x, text), dy in zip(ends, offsets):
        ax.annotate(text, (x, value), xytext=(10, dy), textcoords="offset points",
                    va="center", fontsize=9, color=INK)


def acks_panel(ax, series, ylabel, label_fmt, tick_fmt):
    ends = []
    for acks, (b, m, lo, hi) in series.items():
        color, marker = ACKS_STYLE[acks]
        x = [str(v) for v in b]
        ax.plot(x, m, color=color, linewidth=2, marker=marker, markersize=8,
                markeredgecolor="white", markeredgewidth=2, label=f"acks={acks}", zorder=3)
        ax.vlines(x, lo, hi, color=color, linewidth=2, alpha=0.5, zorder=2)
        ends.append((m[-1], x[-1], f"acks={acks}  {label_fmt(m[-1])}"))
    end_labels(ax, ends)
    log_axis(ax, tick_fmt)
    ax.set_xlabel("records per produce request (batch size)", color=INK2, fontsize=9)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)
    ax.margins(x=0.3)


def plot_crash(rows, plt):
    have_scan = all(r.get("scan_bytes") for r in rows)
    fig, ax = plt.subplots(figsize=(7.5, 4.4), dpi=150)
    style(ax)
    for (color, marker), batch in zip(SLOTS, crash_batches(rows)):
        rs = [r for r in rows if int(r.get("batch") or 10) == batch]
        xs = [num(r["scan_bytes"]) / 1e6 if have_scan else num(r["kill_at_s"]) for r in rs]
        ys = [num(r["serving_again_ms"]) for r in rs]
        pts = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
        if not pts:
            continue
        xs, ys = [p[0] for p in pts], [p[1] for p in pts]
        label = f"batch {batch}"
        f = fit(xs, ys) if len(pts) > 2 else None
        if f:
            a, b, r = f
            unit = "MB" if have_scan else "s of load"
            label += f": {a:.0f} ms + {b:.1f} ms per {unit} (r = {r:.2f})"
            ax.plot([min(xs), max(xs)], [a + b * min(xs), a + b * max(xs)], color=color, linewidth=1,
                    linestyle="--", zorder=2)
        ax.scatter(xs, ys, s=56, color=color, marker=marker, edgecolors="white", linewidths=1.5,
                   label=label, zorder=3)
    ax.set_ylim(bottom=0)
    ax.set_xlim(left=0)
    ax.set_xlabel("MB of log recovery had to scan (newest segment of each partition)" if have_scan
                  else "seconds of load before the kill", color=INK2, fontsize=9)
    ax.set_ylabel("kill to leading again, ms", color=INK2, fontsize=9)
    ax.set_title("Crash recovery: restart, log scan, re-register", loc="left", color=INK, fontsize=11)
    ax.legend(frameon=False, fontsize=8.5, loc="upper left", labelcolor=INK)
    footnote(fig, "One broker, acks=all load from 4 threads; one point per trial, half of them with a "
             "simulated torn write.")
    save(fig, "crash_recovery.png")
    plt.close(fig)


def plot_ack_levels(rows, plt):
    fs = fsyncs(rows)
    rate_fmt = (lambda v: f"{v:,.0f}/s", lambda v: f"{v / 1000:g}k" if v >= 1000 else f"{v:g}")
    fig, axes = plt.subplots(1, len(fs), figsize=(6.2 * len(fs), 4.4), dpi=150, sharey=True, squeeze=False)
    for i, (ax, fsync) in enumerate(zip(axes[0], fs)):
        style(ax)
        acks_panel(ax, per_acks(rows, fsync, "records_per_s"), "records/s (log scale)" if i == 0 else "",
                   *rate_fmt)
        ax.set_title(f"Throughput, {FSYNC_NAME[fsync]}", loc="left", color=INK, fontsize=11)
    axes[0][0].legend(frameon=False, fontsize=9, loc="upper left", labelcolor=INK)
    footnote(fig, "3 brokers, replication factor 3, 4 producer threads, 100-byte records. "
             "Line: median of runs; bar: min to max.")
    save(fig, "ack_levels_throughput.png")
    plt.close(fig)

    cols = [("p50_ms", "p50"), ("p99_ms", "p99")]
    fig, axes = plt.subplots(len(fs), 2, figsize=(11, 4.2 * len(fs)), dpi=150, sharey=True, squeeze=False)
    for i, fsync in enumerate(fs):
        for j, (col, name) in enumerate(cols):
            ax = axes[i][j]
            style(ax)
            acks_panel(ax, per_acks(rows, fsync, col), "batch latency, ms (log scale)" if j == 0 else "",
                       lambda v: f"{v:.2f} ms", lambda v: f"{v:g}")
            ax.set_title(f"Latency {name}, {FSYNC_NAME[fsync]}", loc="left", color=INK, fontsize=11)
    axes[0][0].legend(frameon=False, fontsize=9, loc="upper left", labelcolor=INK)
    footnote(fig, "Per batch, send to acknowledgement. Line: median of runs; bar: min to max.")
    save(fig, "ack_levels_latency.png")
    plt.close(fig)


def plot_partitions(rows, plt):
    counts = sorted({int(r["partitions"]) for r in rows})
    m, lo, hi = [], [], []
    for p in counts:
        vals = [num(r["records_per_s"]) for r in rows if int(r["partitions"]) == p and num(r["records_per_s"])]
        m.append(statistics.median(vals))
        lo.append(min(vals))
        hi.append(max(vals))
    fig, ax = plt.subplots(figsize=(7, 4.2), dpi=150)
    style(ax)
    color, marker = SLOTS[0]
    x = [str(p) for p in counts]
    ax.vlines(x, lo, hi, color=color, linewidth=2, alpha=0.5, zorder=2)
    ax.plot(x, m, color=color, linewidth=2, marker=marker, markersize=8, markeredgecolor="white",
            markeredgewidth=2, zorder=3)
    for xi, v in zip(x, m):
        ax.annotate(f"{v:,.0f}/s", (xi, v), xytext=(0, 10), textcoords="offset points", ha="center",
                    fontsize=9, color=INK)
    from matplotlib.ticker import FuncFormatter
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:g}k" if v else "0"))
    ax.set_ylim(bottom=0, top=max(hi) * 1.15)
    ax.set_xlabel("partitions of the topic (3 brokers, replication factor 3)", color=INK2, fontsize=9)
    ax.set_ylabel("records/s", color=INK2, fontsize=9)
    ax.set_title("Throughput by partition count", loc="left", color=INK, fontsize=11)
    threads = {r.get("threads") for r in rows} - {None, ""}
    who = f"{threads.pop()} producer threads, " if len(threads) == 1 else ""
    acks = {r.get("acks") for r in rows} - {None, ""}
    level = f"acks={acks.pop()}, " if len(acks) == 1 else ""
    footnote(fig, f"{level}{who}batches of 10, 100-byte records. Line: median of runs; bar: min to max.")
    save(fig, "partitions.png")
    plt.close(fig)


def plot_failover(rows, plt):
    fig, ax = plt.subplots(figsize=(7, 4.6), dpi=150)
    style(ax)
    sessions = sorted({int(r["session_ms"]) for r in rows})
    # The session timeout itself, as a reference.
    ax.plot(sessions, sessions, color=INK2, linewidth=1, linestyle="--", zorder=1)
    ax.annotate("session timeout", (sessions[-1], sessions[-1]), xytext=(6, -12), textcoords="offset points",
                fontsize=8.5, color=INK2)
    for col, label, (color, marker), dx in [("declared_dead_ms", "declared dead", SLOTS[0], -60),
                                             ("writes_back_ms", "writes acknowledged again", SLOTS[1], 60)]:
        xs, ys, mx, my = [], [], [], []
        for s in sessions:
            vals = [num(r[col]) for r in rows if int(r["session_ms"]) == s and num(r[col]) is not None]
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
    crash, thr, dur = read("crash"), read("ack_levels_throughput"), read("ack_levels_durability")
    parts_rows, fo, foc = read("partitions"), read("failover"), read("failover_checks")
    parts = []
    if crash:
        parts.append(crash_table(crash))
    if thr:
        parts.append(throughput_table(thr))
    if dur:
        parts.append(durability_table(dur))
    if parts_rows:
        parts.append(partitions_table(parts_rows))
    if fo:
        parts.append(failover_table(fo, foc))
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
    if crash:
        plot_crash(crash, plt)
    if thr:
        plot_ack_levels(thr, plt)
    if parts_rows:
        plot_partitions(parts_rows, plt)
    if fo:
        plot_failover(fo, plt)
    print(f"figures: {OUT}/")


if __name__ == "__main__":
    main()
