#!/usr/bin/env bash
#
# Checks Tributary's failure behaviour on a real cluster, scenario by
# scenario, and prints PASS or FAIL for each.
#
#   scripts/scenarios.sh [CONFIG]          (default config/cluster.conf)
#
# Run it from the repository root on the controller's host, with nothing
# else running. 
#
# Exit status: 0 if every scenario passed. Logs of each run are kept in
# /tmp/$USER/runs/scenarios/.

# shellcheck disable=1091
source "$(dirname "$0")/../experiments/lib.sh"

CFG=${1:-config/cluster.conf}
[ -f "$CFG" ] || die "no config $CFG"
[ "$(sed 's/#.*//' "$CFG" | awk '$1 == "broker"' | wc -l)" -eq 3 ] ||
    die "these scenarios assume exactly 3 brokers (ids 1-3), like config/cluster.conf"
preflight "$CFG"
cleanup_on_exit "$CFG"
OUT=$RUNS/scenarios
rm -rf "$OUT"
mkdir -p "$OUT"

SESSION_MS=$(cfg_value "$CFG" session_timeout_ms 3000)
# Long enough for the controller to declare a broker dead: one session
# timeout, plus its check interval and some slack.
DEAD_WAIT=$(awk -v s="$SESSION_MS" 'BEGIN { printf "%.1f", s / 1000 + 1.5 }')
DATA=$(data_dir "$CFG")
PASSED=0
FAILED=0

result() { # NAME OK DETAIL
    if [ "$2" = 1 ]; then
        PASSED=$((PASSED + 1))
        printf '\n  PASS  %s\n        %s\n\n' "$1" "$3"
    else
        FAILED=$((FAILED + 1))
        printf '\n  FAIL  %s\n        %s\n\n' "$1" "$3"
    fi
}
broker_host() { sed 's/#.*//' "$CFG" | awk -v id="$1" '$1 == "broker" && $2 == id { print $3 }'; }
epoch_of() { table "$CFG" | awk -v t="$1" -v p="$2" '$1 == "partition" && $2 == t && $3 == p { print $5 }'; }
isr_of() { table "$CFG" | awk -v t="$1" -v p="$2" '$1 == "partition" && $2 == t && $3 == p { print $7 }'; }
broker_epochs() { table "$CFG" | awk '$1 == "broker"' | sort; }
produce_one() { # ACKS VALUE: one record to orders-0; prints the producer's verdict
    echo "$2" | "$BIN/produce" --config "$CFG" --topic orders --partition 0 --acks "$1" 2>&1 | tail -1
}
# "BROKER PARTITION CHECKSUM" for every replica on every broker: a checksum
# of the partition's segment files, concatenated in offset order.
replica_checksums() {
    local id
    for id in 1 2 3; do
        on_host "$(broker_host "$id")" "for d in $DATA/broker-$id/*/; do
            [ -d \"\$d\" ] || continue
            printf '%s %s %s\n' $id \"\$(basename \"\$d\")\" \"\$(cat \"\$d\"*.log 2> /dev/null | md5sum | cut -c1-12)\"
        done"
    done
}
# Prints the partitions whose replicas differ (nothing if all agree).
differing_replicas() {
    replica_checksums | awk '{ seen[$2] = seen[$2] " " $1 ":" $3; sums[$2, $3] = 1; n[$2]++ }
        END { for (k in seen) { c = 0; for (s in sums) { split(s, a, SUBSEP); if (a[1] == k) c++ }
              if (c > 1) print k seen[k] } }'
}
fenced_counts() { # one "broker-N.log:COUNT" per broker, from logs collected into DIR
    $S collect "$CFG" "$1" > /dev/null
    grep -c fenced_self "$1"/broker-*.log | sed 's|.*/||'
}

note "scenarios on $CFG (session timeout ${SESSION_MS} ms); logs in $OUT"

# --- 1 and 2 -----------------------------------------------------------------
note "1. leader crash under acks=all load"
R=$OUT/1-leader-crash
mkdir -p "$R"
fresh "$CFG"
wait_full "$CFG" 3 30 || die "cluster not ready"
start_load "$CFG" "$R" --threads 4 --batch 10 --duration 15 --acks all --acks-out "$R/acks.txt"
sleep 3
old=$(leader "$CFG" orders 0)
old_epoch=$(epoch_of orders 0)
$S kill "$CFG" "$old" > /dev/null
sleep "$DEAD_WAIT"
new=$(leader "$CFG" orders 0)
new_epoch=$(epoch_of orders 0)
sleep 2
$S start "$CFG" "$old" > /dev/null
wait_load
wait_full "$CFG" 3 30
check "$CFG" "$R"
verdict=$(json "$R/check.json" 'd["ok"]' 'd["acked"]' 'd["lost"]' 'd["out_of_order"]' 'd["duplicates"]')
IFS=, read -r ok acked lost ooo dups <<< "$verdict"
pass=0
[ "$ok" = True ] && [ "$lost" = 0 ] && [ "$ooo" = 0 ] && [ -n "$new" ] && [ "$new" != "$old" ] &&
    [ "$new" -ge 0 ] && [ "$new_epoch" -gt "$old_epoch" ] && pass=1
result "1. acknowledged writes survive a leader crash" $pass \
    "killed leader $old of orders-0 (epoch $old_epoch); new leader $new at epoch $new_epoch; checker: $acked acked, $lost lost, $ooo out of order, $dups duplicates"

note "2. replicas identical after the failover and catch-up"
sleep 2
replica_checksums > "$OUT/2-checksums.txt"
diff=$(differing_replicas)
count=$(awk '{ print $2 }' "$OUT/2-checksums.txt" | sort -u | wc -l)
pass=0
[ -z "$diff" ] && [ "$count" -gt 0 ] && pass=1
result "2. every partition's replicas are byte-for-byte identical" $pass \
    "$count partitions compared across 3 replicas${diff:+; differing: $diff} (checksums in $OUT/2-checksums.txt)"

# --- 3 and 4 -----------------------------------------------------------------
note "3. two of three brokers down"
fresh "$CFG"
wait_full "$CFG" 3 30 || die "cluster not ready"
$S kill "$CFG" 2 3 > /dev/null
sleep "$DEAD_WAIT"
isr=$(isr_of orders 0)
all_out=$(produce_one all "should-be-refused")
one_out=$(produce_one 1 "only-on-broker-1")
pass=0
[ "$isr" = 1 ] && [[ "$all_out" == *NOT_ENOUGH_REPLICAS* ]] && [[ "$one_out" == *offset* ]] && pass=1
result "3. acks=all refused below min_insync_replicas, acks=1 accepted" $pass \
    "orders-0 ISR = {$isr}; acks=all: ${all_out#-> }; acks=1: ${one_out#-> }"

note "4. the last in-sync replica dies too"
$S kill "$CFG" 1 > /dev/null
sleep "$DEAD_WAIT"
offline=$(leader "$CFG" orders 0)
$S start "$CFG" 2 3 > /dev/null
sleep "$DEAD_WAIT"
still=$(leader "$CFG" orders 0)
$S start "$CFG" 1 > /dev/null
wait_full "$CFG" 3 30
back=$(leader "$CFG" orders 0)
record=$(timeout 15 "$BIN/consume" --config "$CFG" --topic orders --partition 0 --to-end 2> /dev/null | grep -c only-on-broker-1)
sleep 2
diff=$(differing_replicas | grep '^orders-0 ')
pass=0
[ "$offline" = -1 ] && [ "$still" = -1 ] && [ "$back" = 1 ] && [ "$record" = 1 ] && [ -z "$diff" ] && pass=1
result "4. no unclean election: offline until the in-sync replica returns" $pass \
    "orders-0 leader with 1 dead: $offline; with 2 and 3 back but 1 dead: $still; once 1 returned: $back; acks=1 record found $record time(s); replicas ${diff:+NOT }identical"

# --- 5 and 6 -----------------------------------------------------------------
note "5. controller restart shorter than the session timeout"
fresh "$CFG"
wait_full "$CFG" 3 30 || die "cluster not ready"
before=$(broker_epochs)
$S kill "$CFG" c > /dev/null
sleep 1
$S start "$CFG" c > /dev/null
sleep "$DEAD_WAIT"
after=$(broker_epochs)
fenced=$(fenced_counts "$OUT/5-logs" | tr '\n' ' ')
write=$(produce_one all "after-short-restart")
pass=0
[ "$before" = "$after" ] && ! [[ "$fenced" =~ :[1-9] ]] && [[ "$write" == *offset* ]] && pass=1
result "5. short controller restart: nothing changes" $pass \
    "broker epochs $( [ "$before" = "$after" ] && echo unchanged || echo CHANGED); fenced_self per broker: $fenced; acks=all write: ${write#-> }"

note "6. controller outage longer than the session timeout"
$S kill "$CFG" c > /dev/null
sleep "$(awk -v s="$SESSION_MS" 'BEGIN { printf "%.1f", s / 1000 + 3 }')"
$S start "$CFG" c > /dev/null
wait_full "$CFG" 3 30
after2=$(broker_epochs)
fenced=$(fenced_counts "$OUT/6-logs" | tr '\n' ' ')
write=$(produce_one all "after-long-outage")
pass=0
[ "$before" = "$after2" ] && [ "$(echo "$fenced" | grep -o ':1' | wc -l)" = 3 ] && [[ "$write" == *offset* ]] && pass=1
result "6. long controller outage: each broker fences itself once, then recovers" $pass \
    "fenced_self per broker: $fenced; broker epochs $( [ "$before" = "$after2" ] && echo unchanged || echo CHANGED); acks=all write: ${write#-> }"

$S clean "$CFG" > /dev/null
echo "scenarios: $PASSED passed, $FAILED failed"
[ "$FAILED" -eq 0 ]
