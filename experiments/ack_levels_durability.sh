#!/usr/bin/env bash
#
# What acks=1 risks: acknowledged writes lost when a leader dies.
#
#   experiments/ack_levels_durability.sh [CONFIG]     (default config/cluster.conf)

# shellcheck disable=1091
source "$(dirname "$0")/lib.sh"

CFG=${1:-config/cluster.conf}
REPS=${REPS:-3}
KILLS=${KILLS:-3}
DOWN=${DOWN:-5}
NAME=ack_levels_durability
OUT=$RESULTS/$NAME.csv
[ -f "$CFG" ] || die "no config $CFG"
# Enough load for every kill: each takes about DOWN + 5 s settling + a few
# seconds for ssh and rejoining. The kill loop stops early if the load ends.
DURATION=$((KILLS * (DOWN + 12) + 10))

preflight "$CFG"
cleanup_on_exit "$CFG"
mkdir -p "$RESULTS"
rm -rf "${RUNS:?}/$NAME"
echo "rep,acks,kills,acked,lost,moved,out_of_order,duplicates,unacknowledged,records_per_s,errors" > "$OUT"
note "$NAME: $((REPS * 2)) runs of $DURATION s, $KILLS leader kills each, on $CFG; results in $OUT"

for rep in $(seq "$REPS"); do
    for acks in 1 all; do
        R=$RUNS/$NAME/rep$rep-acks$acks
        mkdir -p "$R/logs"
        fresh "$CFG"
        start_load "$CFG" "$R" --threads 4 --batch 10 --duration "$DURATION" --acks "$acks" \
            --acks-out "$R/acks.txt" --latency-out "$R/lat.csv"
        kills=$(kill_leaders "$CFG" "$R" "$KILLS" "$DOWN" 3)
        wait_load
        # Let a just-restarted broker rejoin before reading back.
        wait_full "$CFG" 3 30
        check "$CFG" "$R"
        $S collect "$CFG" "$R/logs" > /dev/null
        c=$(json "$R/check.json" 'd["acked"]' 'd["lost"]' 'd["moved"]' 'd["out_of_order"]' \
            'd["duplicates"]' 'd["unacknowledged"]')
        l=$(json "$R/summary.json" 'd["records_per_s"]' 'sum(d["errors"].values())')
        echo "$rep,$acks,$kills,$c,$l" >> "$OUT"
        note "rep $rep acks=$acks: $kills kills; acked,lost,moved,out_of_order,dups,unacked = $c"
    done
done
$S clean "$CFG" > /dev/null

python3 - "$OUT" << 'EOF'
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
for acks in ("1", "all"):
    rs = [r for r in rows if r["acks"] == acks]
    lost = [int(r["lost"] or 0) for r in rs]
    kills = sum(int(r["kills"] or 0) for r in rs)
    print(f"E3 durability acks={acks}: {len(rs)} runs, {kills} leader kills, "
          f"acknowledged records lost per run: {lost}")
EOF
