#!/usr/bin/env python3
"""Timeline of leader failovers, from a run directory.

    python3 analysis/failover_timeline.py RUN_DIR KILL_US BROKER [TOPIC] [PARTITION]
    python3 analysis/failover_timeline.py RUN_DIR --kills FILE [TOPIC] [PARTITION]

Add --csv (anywhere) for one CSV row per kill instead of text: the columns
are named in its header line; times are milliseconds after the kill, empty
if the event never happened.

RUN_DIR holds lat.csv (from loadgen --latency-out) and logs/ (from
cluster.sh collect). KILL_US is when the broker was killed, in wall-clock
microseconds: the number at the end of "cluster.sh kill"'s output line,
which is read on the broker's own host just before the signal. BROKER is
the killed broker's id. TOPIC (default orders) is the topic loadgen wrote
to; PARTITION (default 0) the partition whose election is shown step by
step.

With --kills, FILE has one "KILL_US BROKER" line per kill, in order, and
each failover is reported up to the next kill, so a later kill's delays
aren't blamed on an earlier one.

For each kill, relative to the kill:
  - when the controller declared the broker dead (broker_expired)
  - for PARTITION, if the broker led it: when a new leader was elected
    (leader_elected), started serving (became_leader), and first
    acknowledged a write again
  - across every TOPIC partition the broker led (those whose leadership
    moved off it): when the last of them acknowledged a write again (how
    long some of the topic couldn't take writes), the longest wait any
    batch to them saw (what a producer felt), and the batches that failed,
    by error
  - across every TOPIC partition it was an in-sync replica of, led or
    followed: the longest batch wait and the failed batches. acks=all
    writes to a partition it only followed stall too, until the controller
    takes it out of the ISR

Times come from different machines' clocks (NTP-synchronised on Khoury,
usually to within a millisecond or two), so treat sub-10 ms differences
with suspicion.
"""

import collections
import csv
import glob
import json
import os
import sys


def usage(message=None):
    if message:
        print(f"failover_timeline.py: {message}", file=sys.stderr)
    print(__doc__, file=sys.stderr)
    sys.exit(2)


def as_int(text, what):
    try:
        return int(text)
    except ValueError:
        hint = ""
        if text in ("running", "killed", "stopped"):
            hint = (" (that's the last word of a cluster.sh line without a time:"
                    " was the broker already down, or a different one killed?)")
        usage(f"{what} must be a number, got '{text}'{hint}")


def load_events(run):
    events = []
    paths = glob.glob(os.path.join(run, "logs", "*.log"))
    if not paths:
        usage(f"no logs in {os.path.join(run, 'logs')} (run cluster.sh collect CONFIG RUN_DIR/logs)")
    for path in paths:
        with open(path) as f:
            for line in f:
                if line.strip():
                    events.append(json.loads(line))
    return events


def load_batches(run):
    path = os.path.join(run, "lat.csv")
    if not os.path.exists(path):
        usage(f"no {path} (run loadgen with --latency-out RUN_DIR/lat.csv)")
    with open(path) as f:
        return [(int(r["partition"]), int(r["send_us"]), int(r["latency_us"]), r["error"])
                for r in csv.DictReader(f)]


CSV_COLUMNS = ["kill_us", "broker", "declared_dead_ms", "elected_ms", "serving_ms",
               "first_ack_ms", "writes_back_ms", "longest_wait_led_ms", "longest_wait_isr_ms",
               "failed_batches", "partitions_led", "partitions_in_isr"]


def report(events, batches, kill, broker, end, topic, partition, as_csv=False):
    def in_window(e, event):
        return e.get("event") == event and kill <= e["ts_us"] < end

    def first(event, **match):
        times = [e["ts_us"] for e in events
                 if in_window(e, event) and all(e.get(k) == v for k, v in match.items())]
        return min(times) if times else None

    def ms(t):
        return "never" if t is None else f"{(t - kill) / 1000:8.1f} ms"

    expired = first("broker_expired", broker=broker)
    # The partitions of TOPIC this broker led: their leadership moved off it.
    moved = {}
    for e in events:
        if (in_window(e, "leader_elected") and e.get("previous_leader") == broker
                and e.get("topic") == topic):
            moved.setdefault(e["partition"], e)
    # Every partition of TOPIC it was an in-sync replica of: led, or followed.
    # acks=all writes to a partition it followed also wait, until it is
    # taken out of the ISR (by the controller when it declares the broker
    # dead, or earlier by the leader if the lag limit is shorter).
    in_isr = set(moved)
    for e in events:
        if in_window(e, "isr_changed") and e.get("topic") == topic:
            before = str(e.get("previous_isr", "")).split(",")
            after = str(e.get("isr", "")).split(",")
            if str(broker) in before and str(broker) not in after:
                in_isr.add(e["partition"])
    serving = {}
    for p, e in moved.items():
        serving[p] = first("became_leader", topic=topic, partition=p) if e["leader"] >= 0 else None

    # Batches finishing after the kill and sent before the next one.
    first_ack = {}
    longest, longest_any, any_after = 0, 0, False
    failed, failed_any = collections.Counter(), collections.Counter()
    for p, sent, latency, error in batches:
        done = sent + latency
        if done < kill or sent >= end:
            continue
        any_after = True
        if p in in_isr:
            longest_any = max(longest_any, latency)
            if error != "NONE":
                failed_any[error] += 1
        if p not in moved:
            continue
        longest = max(longest, latency)
        if error != "NONE":
            failed[error] += 1
        elif serving.get(p) is not None and done >= serving[p]:
            first_ack[p] = min(first_ack.get(p, done), done)

    if as_csv:
        def num(t):
            return "" if t is None else f"{(t - kill) / 1000:.1f}"
        e = moved.get(partition)
        all_back = max(first_ack.values()) if moved and all(p in first_ack for p in moved) else None
        row = [kill, broker, num(expired), num(e["ts_us"]) if e else "",
               num(serving.get(partition)) if e else "", num(first_ack.get(partition)) if e else "",
               num(all_back), f"{longest / 1000:.1f}", f"{longest_any / 1000:.1f}",
               sum(failed_any.values()), len(moved), len(in_isr)]
        print(",".join(str(x) for x in row))
        return

    print(f"broker {broker} killed: declared dead {ms(expired).strip()}")
    if partition in moved:
        e = moved[partition]
        leader = e["leader"] if e["leader"] >= 0 else "none (offline)"
        print(f"  {topic}-{partition}: new leader {leader}")
        print(f"    new leader elected {ms(e['ts_us'])}")
        print(f"    new leader serving {ms(serving[partition])}")
        print(f"    first write acked  {ms(first_ack.get(partition))}")
    else:
        print(f"  {topic}-{partition}: not led by broker {broker}; no election")
    if not moved:
        print(f"  broker {broker} led no {topic} partitions")
        return
    names = ",".join(str(p) for p in sorted(moved))
    all_back = None
    if all(p in first_ack for p in moved):
        all_back = max(first_ack.values())
    print(f"  all {len(moved)} partitions it led ({topic} {names}):")
    print(f"    writes acked again {ms(all_back)}")
    failures = ", ".join(f"{k}={v}" for k, v in sorted(failed.items())) or "none"
    print(f"    longest batch wait {longest / 1000:8.1f} ms   failed batches: {failures}")
    names = ",".join(str(p) for p in sorted(in_isr))
    failures = ", ".join(f"{k}={v}" for k, v in sorted(failed_any.items())) or "none"
    print(f"  all {len(in_isr)} partitions it was in the ISR of ({topic} {names}):")
    print(f"    longest batch wait {longest_any / 1000:8.1f} ms   failed batches: {failures}")
    if not any_after:
        print("    (no batches finished after the kill: had the load already ended?)")


def main():
    args = sys.argv[1:]
    as_csv = "--csv" in args
    args = [a for a in args if a != "--csv"]
    if len(args) >= 3 and args[1] == "--kills":
        run, kills_file, rest = args[0], args[2], args[3:]
        kills = []
        with open(kills_file) as f:
            for n, line in enumerate(f, 1):
                fields = line.split()
                if not fields:
                    continue
                if len(fields) != 2:
                    usage(f"{kills_file} line {n}: expected 'KILL_US BROKER', got '{line.strip()}'")
                kills.append((as_int(fields[0], f"{kills_file} line {n}: KILL_US"),
                              as_int(fields[1], f"{kills_file} line {n}: BROKER")))
    elif len(args) >= 3:
        run, rest = args[0], args[3:]
        kills = [(as_int(args[1], "KILL_US"), as_int(args[2], "BROKER"))]
    else:
        usage()
    topic = rest[0] if len(rest) > 0 else "orders"
    partition = as_int(rest[1], "PARTITION") if len(rest) > 1 else 0

    events, batches = load_events(run), load_batches(run)
    kills.sort()
    if as_csv:
        print(",".join(CSV_COLUMNS))
    for i, (kill, broker) in enumerate(kills):
        end = kills[i + 1][0] if i + 1 < len(kills) else float("inf")
        if i and not as_csv:
            print()
        report(events, batches, kill, broker, end, topic, partition, as_csv)


if __name__ == "__main__":
    main()
