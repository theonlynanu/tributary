#!/usr/bin/env bash
#
# How long a leader failure stops writes, against the session timeout.
#
#   experiments/failover.sh [CONFIG]       (default config/cluster.conf)

# shellcheck disable=1091
source "$(dirname "$0")/lib.sh"

BASE=${1:-config/cluster.conf}
SESSIONS=${SESSIONS:-1000 2000 3000 5000}
REPS=${REPS:-2}
KILLS=${KILLS:-3}
NAME=failover
OUT=$RESULTS/$NAME.csv
[ -f "$BASE" ] || die "no config $BASE"

preflight "$BASE"
cleanup_on_exit "$BASE"
mkdir -p "$RESULTS"
rm -rf "${RUNS:?}/$NAME"
header=$(python3 -c 'import sys; sys.path.insert(0, "analysis"); import failover_timeline as f; print(",".join(f.CSV_COLUMNS))')
echo "session_ms,rep,$header" >"$OUT"
echo "session_ms,rep,kills,ok,lost" >"$RESULTS/${NAME}_checks.csv"
note "$NAME: session timeouts $SESSIONS ms, $REPS reps, $KILLS kills each, from $BASE; results in $OUT"

for rep in $(seq "$REPS"); do
	for session in $SESSIONS; do
		CFG=experiments/generated/failover-session-$session.conf
		make_config "$BASE" "$CFG" session_timeout_ms "$session" heartbeat_interval_ms 250
		CLEANUP_CFG=$CFG
		down=$(((session + 999) / 1000 + 3))
		duration=$((KILLS * (down + 12) + 10))
		R=$RUNS/$NAME/session$session-rep$rep
		mkdir -p "$R/logs"
		fresh "$CFG"
		start_load "$CFG" "$R" --threads 4 --batch 10 --duration "$duration" --acks all \
			--acks-out "$R/acks.txt" --latency-out "$R/lat.csv"
		kills=$(kill_leaders "$CFG" "$R" "$KILLS" "$down" 3)
		wait_load
		wait_full "$CFG" 3 30
		check "$CFG" "$R"
		$S collect "$CFG" "$R/logs" >/dev/null
		$S clean "$CFG" >/dev/null
		if [ "$kills" -gt 0 ]; then
			python3 analysis/failover_timeline.py "$R" --kills "$R/kills.txt" --csv | tail -n +2 |
				sed "s/^/$session,$rep,/" >>"$OUT"
		fi
		verdict=$(json "$R/check.json" 'd["ok"]' 'd["lost"]')
		note "session $session ms, rep $rep: $kills kills; checker ok,lost = $verdict"
		echo "$session,$rep,$kills,$verdict" >>"$RESULTS/${NAME}_checks.csv"
	done
done
export CLEANUP_CFG=$BASE

python3 - "$OUT" <<'EOF'
import csv, statistics, sys
rows = list(csv.DictReader(open(sys.argv[1])))
print("session_ms  kills  declared dead (median ms)  writes back (median ms)")
for s in sorted({int(r["session_ms"]) for r in rows}):
    rs = [r for r in rows if int(r["session_ms"]) == s]
    def med(col):
        xs = [float(r[col]) for r in rs if r[col]]
        return f"{statistics.median(xs):8.0f}" if xs else "       -"
    print(f"{s:10d}  {len(rs):5d}  {med('declared_dead_ms'):>25}  {med('writes_back_ms'):>23}")
EOF
