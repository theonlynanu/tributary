#!/usr/bin/env bash
#
# Storage crash recovery.
#
#   ./experiments/crash.sh [CONFIG]         (default config/single.conf)

# shellcheck disable=1091
source "$(dirname "$0")/lib.sh"

CFG=${1:-config/single.conf}
TRIALS=${TRIALS:-20}
BATCHES=${BATCHES:-1 10 100}
DURATION=${DURATION:-10}
NAME=crash
OUT=$RESULTS/$NAME.csv
[ "$DURATION" -ge 6 ] || die "DURATION must be at least 6"
[ -f "$CFG" ] || die "no config $CFG"

preflight "$CFG"
cleanup_on_exit "$CFG"
mkdir -p "$RESULTS"
rm -rf "${RUNS:?}/$NAME"
BROKER_HOST=$(sed 's/#.*//' "$CFG" | awk '$1 == "broker" && $2 == 1 { print $3 }')
DATA=$(data_dir "$CFG")
echo "trial,batch,kill_at_s,log_bytes,scan_bytes,torn_bytes,acked,lost,moved,out_of_order,duplicates,unacknowledged,torn_tail,bytes_removed,serving_again_ms,longest_wait_ms,failed_batches" >"$OUT"
total=$((TRIALS * $(echo "$BATCHES" | wc -w)))
note "$NAME: $TRIALS trials of $DURATION s per batch size ($BATCHES), $total in all, on $CFG; results in $OUT"
note "$NAME: $TRIALS trials of $DURATION s on $CFG; results in $OUT"

trial=0
for batch in $BATCHES; do
	for n in $(seq "$TRIALS"); do
		trial=$((trial + 1))
		R=$RUNS/$NAME/trial-$trial
		mkdir -p "$R/logs"
		fresh "$CFG"
		start_load "$CFG" "$R" --threads 4 --batch "$batch" --duration "$DURATION" --acks all \
			--acks-out "$R/acks.txt" --latency-out "$R/lat.csv"
		# Somewhere between 2 s in and 4 s before the end, to the millisecond.
		kill_at=$(awk -v r="$RANDOM$RANDOM" -v d="$DURATION" 'BEGIN { srand(r); printf "%.3f", 2 + rand() * (d - 6) }')
		sleep "$kill_at"
		k=$($S kill "$CFG" 1 | awk '{ print $NF }')
		# What recovery will have to read: every log file, measured while the
		# broker is down.
		sizes=$(on_host "$BROKER_HOST" "for d in $DATA/broker-1/*/; do ls -l \"\$d\"*.log 2> /dev/null | awk '{ print \$5 }' | tr '\n' ' '; echo; done")
		log_bytes=$(echo "$sizes" | awk '{ for (i = 1; i <= NF; i++) s += $i } END { print s + 0 }')
		scan_bytes=$(echo "$sizes" | awk 'NF { s += $NF } END { print s + 0 }')
		torn=0
		if [ $((n % 2)) -eq 0 ]; then
			# The newest segment of a random orders partition; a prefix of its
			# first batch (a valid-looking header, then nothing) at its end.
			torn=$(awk -v r="$RANDOM" 'BEGIN { srand(r); print 1 + int(rand() * 200) }')
			on_host "$BROKER_HOST" "dir=\$(ls -d $DATA/broker-1/orders-* | shuf -n 1) &&
            seg=\$(ls \"\$dir\"/*.log | tail -1) &&
            head -c $torn \"\$seg\" > /tmp/$USER/torn.bin && cat /tmp/$USER/torn.bin >> \"\$seg\" &&
            rm /tmp/$USER/torn.bin" || die "could not append a torn batch in trial $trial"
		fi
		$S start "$CFG" 1 >/dev/null || die "broker 1 did not restart in trial $trial"
		wait_load
		sleep 1
		check "$CFG" "$R"
		$S collect "$CFG" "$R/logs" >/dev/null

		row=$(
			python3 - "$R" "$k" <<'EOF'
import csv, json, sys
run, kill = sys.argv[1], int(sys.argv[2])
c = json.load(open(f"{run}/check.json"))
torn, removed, serving = 0, 0, ""
for line in open(f"{run}/logs/broker-1.log"):
    e = json.loads(line)
    if e["ts_us"] < kill:
        continue
    if e["event"] == "recovery_truncated":
        torn, removed = 1, removed + int(e.get("bytes_removed", 0))
    if e["event"] == "became_leader" and serving == "":
        serving = f"{(e['ts_us'] - kill) / 1000:.1f}"
longest, failed = 0, 0
for r in csv.DictReader(open(f"{run}/lat.csv")):
    if int(r["send_us"]) + int(r["latency_us"]) >= kill:
        longest = max(longest, int(r["latency_us"]))
        failed += r["error"] != "NONE"
print(",".join(str(x) for x in [c["acked"], c["lost"], c["moved"], c["out_of_order"], c["duplicates"],
                                c["unacknowledged"], torn, removed, serving, f"{longest / 1000:.1f}", failed]))
EOF
		) || row=",,,,,,,,,,"
		echo "$trial,$batch,$kill_at,$log_bytes,$scan_bytes,$torn,$row" >>"$OUT"
		note "trial $trial (batch $batch): kill at ${kill_at}s, log $((log_bytes / 1000000)) MB, torn bytes $torn -> $row"
	done
done
$S stop "$CFG" >/dev/null

python3 - "$OUT" <<'EOF'
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
bad = [r["trial"] for r in rows if r["lost"] != "0" or r["moved"] != "0" or r["out_of_order"] != "0"
       or r["bytes_removed"] != r["torn_bytes"]]
torn = sum(r["torn_bytes"] != "0" for r in rows)
print(f"crash: {len(rows)} trials, {torn} with a simulated torn write; "
      + ("every acknowledged record survived and every torn write was cut exactly"
         if not bad else f"FAILED trials: {' '.join(bad)}"))
EOF
