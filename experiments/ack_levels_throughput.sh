#!/usr/bin/env bash
#
# What each acknowledgement level costs, at several batch sizes.
#
#   experiments/ack_levels_throughput.sh [CONFIG]     (default config/cluster.conf)

# shellcheck disable=1091
source "$(dirname "$0")/lib.sh"

CFG=${1:-config/cluster.conf}
REPS=${REPS:-3}
DURATION=${DURATION:-15}
BATCHES=${BATCHES:-1 10 100}
ACKS=${ACKS:-0 1 all}
THREADS=${THREADS:-4}
NAME=ack_levels_throughput
OUT=$RESULTS/$NAME.csv
[ -f "$CFG" ] || die "no config $CFG"

preflight "$CFG"
cleanup_on_exit "$CFG"
mkdir -p "$RESULTS"
rm -rf "${RUNS:?}/$NAME"
echo "rep,acks,batch,records_per_s,mb_per_s,p50_ms,p95_ms,p99_ms,max_ms,errors" >"$OUT"
runs=$((REPS * $(echo $ACKS | wc -w) * $(echo $BATCHES | wc -w)))
note "$NAME: $runs runs of $DURATION s on $CFG (about $((runs * (DURATION + 8) / 60 + 1)) min); results in $OUT"

for rep in $(seq "$REPS"); do
	for acks in $ACKS; do
		for batch in $BATCHES; do
			R=$RUNS/$NAME/rep$rep-acks$acks-batch$batch
			mkdir -p "$R"
			# A fresh cluster each time, so earlier runs' data (acks=0 with
			# big batches writes gigabytes) doesn't fill /tmp or slow the disk.
			fresh "$CFG"
			wait_full "$CFG" 3 30 || die "cluster not ready (ISRs not full) before $R"
			start_load "$CFG" "$R" --threads "$THREADS" --batch "$batch" --duration "$DURATION" --acks "$acks"
			wait_load
			row=$(json "$R/summary.json" 'd["records_per_s"]' 'd["mb_per_s"]' 'd["latency_ms"]["p50"]' \
				'd["latency_ms"]["p95"]' 'd["latency_ms"]["p99"]' 'd["latency_ms"]["max"]' 'sum(d["errors"].values())')
			echo "$rep,$acks,$batch,$row" >>"$OUT"
			note "rep $rep acks=$acks batch=$batch: $row"
		done
	done
done
$S clean "$CFG" >/dev/null
note "done: $OUT"
