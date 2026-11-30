#!/usr/bin/env bash
#
# Crash-under-load smoke test for one broker (milestone 1).
#
#   scripts/crash_smoke.sh [records] [kill_after_seconds]
#
# Starts a broker on config/single.conf, streams `records` lines into
# orders-0, kill -9s the broker `kill_after_seconds` in, restarts it at once,
# lets the producer finish, then reads the partition back and checks:
#
#   1. offsets are contiguous from 0 (no holes after recovery)
#   2. every acknowledged offset is in the log (acked => durable)
#
# A few lines may fail while the broker is down, and a record may be in the
# log without having been acknowledged (written, then the crash beat the
# reply). Both are allowed under at-least-once delivery.
#
# WIPES /tmp/$USER/tributary-single first. Output goes to /tmp/$USER/crash-smoke.
# Exit status 0 = pass.

set -u
cd "$(dirname "$0")/.."

RECORDS=${1:-20000}
KILL_AFTER=${2:-2}
CFG=config/single.conf
DATA=/tmp/$USER/tributary-single
OUT=/tmp/$USER/crash-smoke
BROKER_BIN=./build/bin/broker
PRODUCE_BIN=./build/bin/produce
CONSUME_BIN=./build/bin/consume

if pgrep -u "$USER" -f 'bin/broker' > /dev/null; then
    echo "A broker is already running. Stop it first:  pkill -u $USER -f bin/broker"
    exit 2
fi

BROKER=""
PRODUCER=""
# Background processes in a script don't get Ctrl-C, so stop them ourselves
# on any exit, including an interrupted one.
cleanup() {
    [ -n "$PRODUCER" ] && kill "$PRODUCER" 2> /dev/null
    [ -n "$BROKER" ] && kill "$BROKER" 2> /dev/null
    wait 2> /dev/null
}
trap cleanup EXIT
trap 'exit 130' INT TERM

start_broker() {
    "$BROKER_BIN" --config "$CFG" --id 1 --log "$OUT/broker.log" 2>> "$OUT/broker.stderr" &
    BROKER=$!
    # Wait until it accepts connections (up to 5 s).
    for _ in $(seq 50); do
        grep -q listening "$OUT/broker.stderr" 2> /dev/null && return 0
        kill -0 "$BROKER" 2> /dev/null || break
        sleep 0.1
    done
    echo "FAIL: broker did not start:"; cat "$OUT/broker.stderr"; exit 1
}

rm -rf "$DATA" "$OUT"
mkdir -p "$OUT"

start_broker
seq 1 "$RECORDS" | "$PRODUCE_BIN" --config "$CFG" --topic orders --partition 0 \
    2> "$OUT/acks.txt" &
PRODUCER=$!

sleep "$KILL_AFTER"
# The braces keep bash's "Killed" job notice out of the output.
{ kill -9 "$BROKER"; wait "$BROKER"; } 2> /dev/null
acked_before=$(grep -c offset "$OUT/acks.txt")
: > "$OUT/broker.stderr"
start_broker
echo "kill -9 after ${KILL_AFTER}s ($acked_before records acked by then), restarted"

wait "$PRODUCER"
PRODUCER=""

# Read the partition back. The consumer polls forever; 3 s is plenty.
timeout 3 "$CONSUME_BIN" --config "$CFG" --topic orders --partition 0 \
    > "$OUT/consumed.txt" 2> /dev/null

acked=$(grep -c offset "$OUT/acks.txt")
failed=$(grep -c failed "$OUT/acks.txt")
max_acked=$(grep offset "$OUT/acks.txt" | awk '{print $4}' | sort -n | tail -1)
consumed=$(wc -l < "$OUT/consumed.txt")
last=$((consumed - 1))
gap=$(awk '$2 != NR - 1 { print NR - 1; exit }' "$OUT/consumed.txt")
recovered=$(grep -c recovery_truncated "$OUT/broker.log")

echo "sent $RECORDS: $acked acked, $failed failed while the broker was down"
echo "log holds offsets 0..$last ($consumed records); highest acked offset ${max_acked:-none}"
echo "recovery truncated a torn batch: $([ "$recovered" -gt 0 ] && echo yes || echo no)"

status=0
if [ -n "$gap" ]; then
    echo "FAIL: offsets not contiguous; first bad position $gap"
    status=1
fi
if [ -n "$max_acked" ] && [ "$max_acked" -gt "$last" ]; then
    echo "FAIL: acked offset $max_acked is missing from the log"
    status=1
fi
[ "$status" -eq 0 ] && echo PASS
exit "$status"
