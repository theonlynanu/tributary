#!/usr/bin/env python3
"""How long a restarted broker took to get back into each ISR.

    python3 analysis/rejoin_times.py CONTROLLER_LOG BROKER

CONTROLLER_LOG is the controller's JSON event log (cluster.sh collect puts
it at RUN_DIR/logs/controller.log). BROKER is the restarted broker's id.

For each time BROKER registered, lists every partition it came back into
(an isr_changed event that adds it), with the delay since registering,
and every partition it had not rejoined by the next registration or the
end of the log. A broker rejoins only after it has fetched everything the
leader had when its term began, so the delay is how long catching up took.
"""

import json
import sys


def main():
    if len(sys.argv) != 3:
        print(__doc__.strip(), file=sys.stderr)
        sys.exit(2)
    path, broker = sys.argv[1], sys.argv[2]
    events = []
    with open(path) as f:
        for line in f:
            if line.strip():
                events.append(json.loads(line))

    def members(text):
        return text.split(",") if text else []

    registrations = [e["ts_us"] for e in events
                     if e.get("event") == "broker_registered" and str(e.get("broker")) == broker]
    if not registrations:
        print(f"broker {broker} never registered in {path}")
        return
    for i, start in enumerate(registrations):
        end = registrations[i + 1] if i + 1 < len(registrations) else float("inf")
        # The partitions it is a replica of but, right after registering, not in the ISR of.
        latest = {}
        for e in events:
            if e["ts_us"] > start:
                break
            if e.get("event") in ("isr_changed", "leader_elected", "partition_offline"):
                latest[(e["topic"], e["partition"])] = e
        rejoined = []
        for e in events:
            if not (start < e["ts_us"] < end) or e.get("event") != "isr_changed":
                continue
            if broker in members(e.get("isr", "")) and broker not in members(e.get("previous_isr", "")):
                rejoined.append(((e["ts_us"] - start) / 1000, f"{e['topic']}-{e['partition']}"))
        print(f"broker {broker} registration {i + 1}:")
        if not rejoined:
            print("  rejoined no ISR (it may never have left one)")
        for delay, name in sorted(rejoined):
            print(f"  {name:12s} back in the ISR {delay:9.1f} ms after registering")
        missing = sorted(k for k, e in latest.items()
                         if broker not in members(e.get("isr", ""))
                         and f"{k[0]}-{k[1]}" not in {n for _, n in rejoined})
        for topic, partition in missing:
            print(f"  {topic}-{partition}: still out of the ISR at the end")


if __name__ == "__main__":
    main()
