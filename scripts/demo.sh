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

# shellcheck disable=1091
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

# Grab config info for text output
BROKERS=$(sed 's/#.*//' "$CFG" | awk '$1 == "broker"' | wc -l)
TOPICS=$(sed 's/#.*//' "$CFG" | awk '$1 == "topics" { print $2 }')
case "$TOPICS" in /*) ;; *) TOPICS=$(dirname "$CFG")/$TOPICS ;; esac
read -r PARTS RF < <(sed 's/#.*//' "$TOPICS" | awk '$1 == "orders" { print $2, $3 }')
MIN_ISR=$(cfg_value "$CFG" min_insync_replicas 2)
[ -n "${RF:-}" ] || die "$CFG has no topic 'orders' (see config/topics.conf)"
[ "$BROKERS" -ge 2 ] && [ "$RF" -ge 2 ] ||
    die "this demo kills a leader and watches a follower take over. It needs at least 2 brokers and a replication factor of at least 2 (try config/local.conf or config/cluster.conf)"
LEFT=$((RF - 1))  # in-sync replicas left once the leader dies
if [ "$LEFT" -ge "$MIN_ISR" ]; then
    ISR_NOTE="which still meets min_insync_replicas $MIN_ISR, so acks=all writes continue"
else
    ISR_NOTE="below min_insync_replicas $MIN_ISR, so acks=all writes are refused (NOT_ENOUGH_REPLICAS) until it returns"
fi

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
    # shellcheck disable=2294
    eval "$@"
}
STATUS="$BIN/status --config $CFG --topic orders"

bold "Tributary demo using $CFG"
say "This demo runs through the core features of Tributary. All of the command lines shown are commands that you can run yourself."
bold "THIS DEMO WILL CLEAN UP ANY EXISTING TRIBUTARY DATA AND LOGS. If you do not want to erase old records or logs, exit this script with Ctrl+C now."
pause

bold "Context"
say "Say we have an online shop. Its checkout, payment and support services write every order event (placed, paid, cancelled) to one shared topic, 'orders'. The warehouse, billing and email services each read that history at their own pace, while the writers don't know or care who reads."
say ""
say "Tributary keeps that log using a controller and $BROKERS brokers. 'orders' is split into $PARTS partitions, each with $RF replicas on different brokers (one leader, $((RF - 1)) follower(s)). Writers send to a partition's leader; followers copy it; an event is committed once every in-sync replica has it."
pause

bold "1. Start the cluster"
say "cluster.sh starts the controller first, then each broker (over ssh for nonlocal hosts). Brokers register with the controller, which gives each partition a leader."
say ""
say "For the demo, we'll first delete data and logs left from any earlier run of this config to start from an empty log."
show scripts/cluster.sh clean "$CFG"
show scripts/cluster.sh start "$CFG"
sleep 1
show "$STATUS --show-help"
say ""
say "Every replica is in sync (ISR = all replicas) and nothing is written yet (high watermark 0). EPOCH 0: no leader has changed yet."

bold "If you'd like to see a live-view of the cluster state, you can run \`./build/bin/status --config $CFG ---watch\` in a separate terminal on this machine."
pause

bold "2. Customers place orders"
say "Each line is one event, keyed by its order ID (using \`produce --keyed\` interpets the first word as the key). One key always maps to one partition, so all of an order's events stay in the order they happened, while different orders spread across partitions and brokers."
say ""
say "Each event is acknowledged with the partition and offset at which it was stored. With acks=all that happens only once every in-sync replica has it: the point at which checkout may tell the customer 'order confirmed'."
show "printf 'order-1001 placed 2 items \$40\norder-1002 placed 1 item \$15\norder-1001 paid \$40\norder-1003 placed 3 items \$72\norder-1002 paid \$15\norder-1001 cancelled by customer\n' | $BIN/produce --config $CFG --topic orders --keyed"
pause

bold "3. Read the history back"
say "The warehouse, billing, and email services will want to see the records written to the 'orders' topic to do their work."
say ""
say "\`consume --to-end\` below reads every committed record in the 'orders' topic, and stops at the latest committed record. "
say ""
say "Each line shows [partition, offset, key(order ID), event]."
show "$BIN/consume --config $CFG --topic orders --to-end"
say ""
say "Order 1001's three events are ordered in their partition, while 1002 and 1003 share a partition. Events of the same order number are always in the correct order, even if records with different order number sit in the same partition. Interleaving is possible, but unimportant, since different orders do not affect each other."
p=$("$BIN/consume" --config "$CFG" --topic orders --to-end 2> /dev/null | awk '$3 == "order-1001" { print $1; exit }')
say ""
say "Each reader keeps its own bookmark: an offset per partition. Say the warehouse worker process responsible for orders-$p has handled offset 0 (order 1001 placed) and wants to read the next two records (starting at offset 1):"
show "$BIN/consume --config $CFG --topic orders --partition $p --offset 1 --count 2"
say ""
say "It sees the payment, then the cancellation, so it never ships a cancelled order. Reading removes nothing, billing and email read the same events with bookmarks of their own."
say ""
say "Consumer applications handle business logic like parsing order numbers, or how to handle cancelled orders. All Tributary does is guarantee a consistently-ordered, durable log of events/messages that they can pull from."
pause

bold "4. A busy afternoon"
say "Using the loadgen tool to simulate a busy checkout, with 4 threads writing numbered order events (acks=all) for 40 s. It logs every acknowledgement it receives (every order a customer was told is confirmed) so we can verify them afterwards."
show "$BIN/loadgen --config $CFG --topic orders --threads 4 --batch 10 --duration 40 --acks all --acks-out $R/acks.txt > $R/summary.json 2> $R/lg.txt &"
export LGPID=$!
sleep 3
show "$STATUS"
say ""
say "High watermarks are climbing: events are being committed on all $RF replicas."
pause

bold "5. A broker crashes"
leader0=$(leader "$CFG" orders "$p")
say "Broker $leader0 leads orders-$p, order 1001's partition (and contains other leader and follower partitions in the orders topic). Using \`kill -9\` here kills the broker with no cleanup, simulating a machine crash (e.g. losing power)."
show scripts/cluster.sh kill "$CFG" "$leader0"
show "$STATUS"
say "Its port is closed, but the controller still counts it alive. The controller waits for the session timeout (${SESSION_MS} ms without a heartbeat) before declaring it dead. Meanwhile, writes to the broker's partitions wait and retry. Customers and consumer services see a slower confirmation, not an error."
sleep "$DEAD_WAIT"
show "$STATUS"
say "Now the controller has declared $leader0 dead. Its partitions have new leaders, chosen from their in-sync replicas, at a higher EPOCH. These leader epochs fence off the old leader, in case if it ever comes back with stale events. The ISRs shrank to the $LEFT remaining replica(s), $ISR_NOTE."
say ""
say "The business continues! The payments service records the refund for order 1001. Same key and same partition, which now has a new leader:"
show "echo 'order-1001 refunded \$40' | $BIN/produce --config $CFG --topic orders --keyed"
pause

bold "6. The broker comes back"
say "The restarted broker recovers its log from disk, registers again, becomes a follower, truncates anything uncommitted, and copies the events it missed from the new leaders. Once caught up it rejoins the ISRs. Leadership stays where it moved."
show scripts/cluster.sh start "$CFG" "$leader0"
wait_full "$CFG" "$RF" 30
show "$STATUS"
pause

bold "7. Check that no confirmed order was lost"
say "Once $leader0 recovers, we can read order 1001's whole history from orders-$p from before the crash and after it."
wait_load
show "$BIN/consume --config $CFG --topic orders --partition $p --to-end | grep ' order-1001 '"
say ""
say "Let's use the checker to read every partition back and compare it with every acknowledgement loadgen received."
show "tail -1 $R/lg.txt"
say ""
say "Its slowest batch (max) is the failover. Writes waited out the session timeout, then went through. Slower, but no errors."
show "$BIN/checker --config $CFG --topic orders --acks $R/acks.txt 2> /dev/null | tail -1"
say ""
say "lost: 0 means that every acknowledged event, (every order a service was told is confirmed) survived the crash and kept its offset and order."
say ""
say "Duplicates, if any, are retries of writes whose acknowledgement was lost in the crash. Tributary's delivery is at-least-once, so a reader like billing is responsible for skipping events it has already applied." 
say "'foreign' counts the order events typed by hand earlier, which loadgen didn't write."
say ""
say "NOTE: The checker is not part of Tributary's core architecture. It's simply a tool paired with the loadgen tool to check behavior in different circumstances."
pause

bold "Done"
say "Stopping the cluster and deleting its data." 
say "To explore by hand: scripts/cluster.sh start $CFG, then status --watch in one terminal, consume in another, produce --keyed in a third, and scripts/cluster.sh kill/start $CFG ID to break things."
say ""
say "You can also make changes to $CFG or create your own config file to see the changes in this demo."
$S clean "$CFG" > /dev/null
