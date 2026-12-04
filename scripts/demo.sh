#!/usr/bin/env bash
#
# A guided tour of Tributary: start a cluster, write and read records, then
# kill a leader under load and watch the cluster fail over and recover.
#
#   scripts/demo.sh [CONFIG]       (default config/local.conf: one machine)
#   scripts/demo.sh config/cluster.conf          (the Khoury cluster)
#
# Every command is printed before it runs ("$ ..."), so the tour doubles as
# a list of commands to try by hand. It pauses for Enter between steps;
# with DEMO_AUTO=1 it runs straight through (a pause becomes 2 s).
#
# For a live view alongside it, run this in a second terminal:
#   ./build/bin/status --config CONFIG --watch
#
# Takes 2-3 minutes. Stops the cluster and deletes its data at the end.

source "$(dirname "$0")/../experiments/lib.sh"

CFG=${1:-config/local.conf}
[ -f "$CFG" ] || die "no config $CFG"
preflight "$CFG"
cleanup_on_exit "$CFG"
R=$RUNS/demo
rm -rf "$R"
mkdir -p "$R"
SESSION_MS=$(cfg_value "$CFG" session_timeout_ms 3000)
DEAD_WAIT=$(awk -v s="$SESSION_MS" 'BEGIN { printf "%.1f", s / 1000 + 1.5 }')

bold() {
    if [ -t 1 ]; then printf '\n\033[1m%s\033[0m\n' "$*"; else printf '\n== %s\n' "$*"; fi
}
say() { printf '%s\n' "$*" | fold -s -w 78; }
pause() {
    if [ "${DEMO_AUTO:-0}" = 1 ] || ! [ -t 0 ]; then
        sleep 2
    else
        read -r -p $'\n[Enter to continue] ' _
    fi
}
show() { # print a command, then run it
    printf '\n$ %s\n' "$*"
    eval "$@"
}
STATUS="$BIN/status --config $CFG --topic orders"

bold "Tributary demo on $CFG"
say "A controller and three brokers. Topic 'orders' has 6 partitions, each with 3 replicas (one leader, two followers). Producers write to a partition's leader; followers copy it; a record is committed once every in-sync replica has it."
pause

bold "1. Start the cluster"
say "cluster.sh starts the controller first, then each broker (over ssh for other hosts). Brokers register with the controller, which assigns leaders."
show scripts/cluster.sh start "$CFG"
sleep 1
show "$STATUS"
say "Every replica is in sync (ISR = all replicas) and nothing is written yet (high watermark 0). EPOCH 0: no leader has changed yet."
pause

bold "2. Write records"
say "produce --keyed: the first word of each line is the key. The same key always goes to the same partition, so one customer's records stay in order. Each line is acknowledged (acks=all: once every in-sync replica has it) with the partition and offset it was written at."
show "printf 'alice paid 20\nbob paid 5\nalice refunded 20\ncarol paid 7\nalice paid 3\n' | $BIN/produce --config $CFG --topic orders --keyed"
pause

bold "3. Read them back"
say "consume --to-end reads everything committed so far and stops. Each line: partition, offset, key, value. Alice's three records are in one partition, in the order they were written."
show "$BIN/consume --config $CFG --topic orders --to-end"
p=$(echo probe | $BIN/produce --config "$CFG" --topic orders --key alice 2>&1 | sed -n 's/.*orders-\([0-9]*\) .*/\1/p')
say ""
say "Reading one partition from a chosen offset, a chosen number of records:"
show "$BIN/consume --config $CFG --topic orders --partition $p --offset 1 --count 2"
pause

bold "4. Put the cluster under load"
say "loadgen writes numbered records from 4 threads (acks=all) for 40 s, and logs every acknowledgement so the checker can verify them later."
show "$BIN/loadgen --config $CFG --topic orders --threads 4 --batch 10 --duration 40 --acks all --acks-out $R/acks.txt > $R/summary.json 2> $R/lg.txt &"
LGPID=$!
sleep 3
show "$STATUS"
say "High watermarks are climbing: records are being committed on all three replicas."
pause

bold "5. Kill a leader"
leader0=$(leader "$CFG" orders 0)
say "Broker $leader0 leads orders-0 (and other partitions). kill -9 it: no clean shutdown, as if the machine crashed."
show scripts/cluster.sh kill "$CFG" "$leader0"
show "$STATUS"
say "Its port is closed, but the controller still counts it alive: it waits for the session timeout (${SESSION_MS} ms without a heartbeat) before declaring it dead. Writes to its partitions are waiting meanwhile."
sleep "$DEAD_WAIT"
show "$STATUS"
say "Declared dead. Its partitions have new leaders, chosen from their in-sync replicas, at a higher EPOCH; leader epochs fence off the old leader if it ever comes back with stale ideas. The ISRs shrank to the two live brokers, which still meets min_insync_replicas 2, so acks=all writes continue."
say ""
say "A write now goes to the new leader:"
show "echo 'written after the failover' | $BIN/produce --config $CFG --topic orders --partition 0"
pause

bold "6. Bring it back"
say "The restarted broker recovers its log from disk, registers again, becomes a follower, truncates anything uncommitted, and copies what it missed from the new leaders. Once caught up it rejoins the ISRs. Leadership stays where it moved."
show scripts/cluster.sh start "$CFG" "$leader0"
wait_full "$CFG" 3 30
show "$STATUS"
pause

bold "7. Check that nothing acknowledged was lost"
say "Waiting for the load to finish, then the checker reads every partition back and compares it with every acknowledgement loadgen received."
wait_load
show "tail -1 $R/lg.txt"
show "$BIN/checker --config $CFG --topic orders --acks $R/acks.txt 2> /dev/null | tail -1"
say "lost 0: every acknowledged record survived the crash, at its offset, in order. Duplicates, if any, are retries of writes whose acknowledgement was lost in the crash: delivery is at-least-once. 'foreign' counts the records typed by hand earlier, which loadgen didn't write."
pause

bold "Done"
say "Stopping the cluster and deleting its data. To explore by hand: scripts/cluster.sh start $CFG, then status --watch in one terminal, consume in another, produce in a third, and scripts/cluster.sh kill/start $CFG ID to break things."
$S clean "$CFG" > /dev/null
