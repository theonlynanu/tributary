#!/usr/bin/env python3
"""Timeline of one leader failover, from a run directory.

    python3 analysis/failover_timeline.py RUN_DIR KILL_US BROKER [TOPIC] [PARTITION]

RUN_DIR holds lat.csv (from loadgen --latency-out) and logs/ (from
cluster.sh collect). KILL_US is when the broker was killed, in wall-clock
microseconds (date +%s%6N just before the kill). BROKER is the killed
broker's id; TOPIC and PARTITION (default orders 0) a partition it led.

Prints, relative to the kill:
  - when the controller declared the broker dead (broker_expired)
  - when it elected a new leader for the partition (leader_elected)
  - when the new leader started serving (became_leader)
  - when the partition first acknowledged a write again
  - the longest wait any batch to that partition saw (what a producer felt)
and how many batches to it failed.

Times come from different machines' clocks (NTP-synchronised on Khoury,
usually to within a millisecond or two), so treat sub-10 ms differences
with suspicion.
"""

import csv
import glob
import json
import os
import sys


def main():
    if len(sys.argv) < 4:
        print(__doc__)
        sys.exit(2)
    run, kill, broker = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    topic = sys.argv[4] if len(sys.argv) > 4 else "orders"
    partition = int(sys.argv[5]) if len(sys.argv) > 5 else 0

    events = []
    for path in glob.glob(os.path.join(run, "logs", "*.log")):
        with open(path) as f:
            for line in f:
                if line.strip():
                    events.append(json.loads(line))

    def first(event, **match):
        times = [e["ts_us"] for e in events
                 if e.get("event") == event and e["ts_us"] >= kill
                 and all(e.get(k) == v for k, v in match.items())]
        return min(times) if times else None

    expired = first("broker_expired", broker=broker)
    elected = first("leader_elected", topic=topic, partition=partition)
    serving = first("became_leader", topic=topic, partition=partition)
    new_leader = next((e.get("leader") for e in events
                       if e.get("event") == "leader_elected" and e["ts_us"] == elected), None)

    acked_after, longest, failed = None, 0, 0
    with open(os.path.join(run, "lat.csv")) as f:
        for row in csv.DictReader(f):
            if row["partition"] != str(partition):
                continue
            sent, latency = int(row["send_us"]), int(row["latency_us"])
            done = sent + latency
            if done < kill:
                continue
            longest = max(longest, latency)
            if row["error"] != "NONE":
                failed += 1
            elif serving is not None and done >= serving:
                acked_after = done if acked_after is None else min(acked_after, done)

    def ms(t):
        return "never" if t is None else f"{(t - kill) / 1000:8.1f} ms"

    print(f"failover of {topic}-{partition}: broker {broker} killed, "
          f"new leader {new_leader if new_leader is not None else '?'}")
    print(f"  declared dead      {ms(expired)}")
    print(f"  new leader elected {ms(elected)}")
    print(f"  new leader serving {ms(serving)}")
    print(f"  first write acked  {ms(acked_after)}")
    print(f"  longest batch wait {longest / 1000:8.1f} ms   failed batches: {failed}")


if __name__ == "__main__":
    main()
