# shellcheck shell=bash
# Shared helpers for experiment scripts. Meant to be sourced, not run directly.
#
# Experiments run from the repository root on the host running the controller
# with scripts/cluster.sh, and will write to experiments/results/<name>.csv
#
# Settings come from environment variables or defaults

set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 2
REPO=$(pwd)
S=scripts/cluster.sh
BIN=./build/bin
SSH=(ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new)
LGPID=""
# RESULTS can be set to keep a run's CSVs apart from the committed ones.
export RESULTS=${RESULTS:-$REPO/experiments/results}
case "$RESULTS" in /*) ;; *) RESULTS=$REPO/$RESULTS ;; esac
export RUNS=/tmp/$USER/runs

die() {
	echo "$(basename "$0"): $*" >&2
	exit 1
}
note() { echo "[$(date +%H:%M:%S)] $*"; }

# -------------------- Config Files --------------------
cfg_value() { # CONFIG KEY DEFAULT
	local v
	v=$(sed 's/#.*//' "$1" | awk -v k="$2" '$1 == "set" && $2 == k { print $3 }' | tail -1)
	echo "${v:-$3}"
}
controller_host() { sed 's/#.*//' "$1" | awk '$1 == "controller" { print $2 }'; }
data_dir() { sed 's/#.*//' "$1" | awk '$1 == "data_dir" { print $2 }' | sed "s/\${USER}/$USER/g"; }
all_hosts() { sed 's/#.*//' "$1" | awk '$1 == "controller" { print $2 } $1 == "broker" { print $3 }' | sort -u; }

make_config() {
	local base=$1 out=$2 dir
	shift 2
	dir=$(cd "$(dirname "$base")" && pwd)
	mkdir -p "$(dirname "$out")"
	awk -v dir="$dir" '$1 == "topics" && $2 !~ /^\// { $2 = dir "/" $2 } { print }' "$base" >"$out"
	while [ $# -ge 2 ]; do
		awk -v k="$1" '!($1 == "set" && $2 == k)' "$out" >"$out.tmp" && mv "$out.tmp" "$out"
		echo "set $1 $2" >>"$out"
		shift 2
	done
}

# -------------------- Hosts --------------------

is_local() {
	case "$1" in
	localhost | 127.0.0.1 | "$(hostname)" | "$(hostname -s)" | "$(hostname -f)") return 0 ;;
	esac
	return 1
}
on_host() { # HOST COMMAND
	if is_local "$1"; then bash -c "$2"; else "${SSH[@]}" "$1" "$2"; fi
}

preflight() { # CONFIG
	local host left
	# Every program, built from the current sources. make -q only checks
	local prog
	for prog in controller broker status produce consume loadgen checker; do
		[ -x "$BIN/$prog" ] || die "no $BIN/$prog: build first (make -j8)"
	done
	make -q apps 2>/dev/null || die "the build is older than the sources: rebuild first (make -j8)"
	if pgrep -u "$USER" -x loadgen >/dev/null; then
		die "a loadgen is still running: pkill -u $USER loadgen"
	fi
	for host in $(all_hosts "$1"); do
		left=$(on_host "$host" "pgrep -u $USER -fl 'bin/[b]roker |bin/[c]ontroller '" 2>/dev/null)
		[ -z "$left" ] || die "still running on $host: $left
  stop it with the config it was started with (scripts/cluster.sh stop CONFIG),
  or: ssh $host pkill -u $USER -f 'bin/broker|bin/controller'"
	done
}

# -------------------- Cluster State --------------------

# The controller's table: "broker ID EPOCH" and
# "partition TOPIC P LEADER EPOCH ISR_VERSION ISR" lines.
table() { # CONFIG
	on_host "$(controller_host "$1")" "cat $(data_dir "$1")/controller/controller.state 2> /dev/null"
}
leader() { # CONFIG TOPIC PARTITION
	table "$1" | awk -v t="$2" -v p="$3" '$1 == "partition" && $2 == t && $3 == p { print $4 }'
}
# Waits until every partition has a leader and REPLICAS in-sync replicas.
# Returns 1 if that takes longer than SECONDS.
wait_full() { # CONFIG REPLICAS SECONDS
	local i
	for i in $(seq "$3"); do
		if table "$1" | awk -v n="$2" '$1 == "partition" { seen = 1; if ($4 < 0 || split($7, a, ",") < n) bad = 1 }
                                       END { exit (bad || !seen) }'; then
			return 0
		fi
		sleep 1
	done
	return 1
}

# A clean cluster: everything killed, data and logs deleted, then started.
fresh() { # CONFIG
	$S clean "$1" >/dev/null || die "cluster.sh clean $1 failed"
	$S start "$1" >/dev/null || die "cluster.sh start $1 failed"
}

# -------------------- Cluster State --------------------

start_load() {
	local cfg=$1 dir=$2
	shift 2
	"$BIN/loadgen" --config "$cfg" --topic orders "$@" >"$dir/summary.json" 2>"$dir/lg.txt" &
	LGPID=$!
}
load_running() { [ -n "$LGPID" ] && kill -0 "$LGPID" 2>/dev/null; }
wait_load() {
	[ -n "$LGPID" ] && wait "$LGPID" 2>/dev/null
	LGPID=""
}

# The checker's JSON verdict for DIR/acks.txt, saved in DIR/check.json.
check() { # CONFIG DIR
	"$BIN/checker" --config "$1" --topic orders --acks "$2/acks.txt" 2>"$2/check.txt" | tail -1 >"$2/check.json"
}

# json FILE EXPR...: prints each Python expression over the JSON object d
# loaded from FILE, comma-separated (empty if the file isn't valid JSON).
json() {
	local f=$1
	shift
	python3 - "$f" "$@" <<'EOF'
import json, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    print(",".join("" for _ in sys.argv[2:]))
    sys.exit(0)
out = []
for expr in sys.argv[2:]:
    try:
        v = eval(expr, {"d": d})
    except Exception:
        v = ""
    out.append(f"{v:.3f}" if isinstance(v, float) else str(v))
print(",".join(out))
EOF
}

# -------------------- Kills --------------------

# kill_leaders CONFIG DIR KILLS DOWN_SECONDS REPLICAS: up to KILLS times,
# while the load runs: wait until every ISR is full (so each kill is a
# single failure), let it settle 5 s, kill -9 the leader of orders-0, keep
# it down DOWN_SECONDS, restart it. Appends "KILL_US BROKER" to
# DIR/kills.txt, the time being cluster.sh's (read on the broker's host
# just before the signal). Prints how many kills it made.
kill_leaders() {
	local cfg=$1 dir=$2 kills=$3 down=$4 replicas=$5 i l k done=0
	for i in $(seq "$kills"); do
		if ! wait_full "$cfg" "$replicas" 60; then
			note "ISR not full after 60 s; no more kills" >&2
			break
		fi
		sleep 5
		if ! load_running; then
			note "load ended before kill $i; no more kills" >&2
			break
		fi
		l=$(leader "$cfg" orders 0)
		k=$($S kill "$cfg" "$l" | awk '{ print $NF }')
		case "$k" in
		'' | *[!0-9]*)
			note "kill of broker $l printed no time; stopping kills" >&2
			break
			;;
		esac
		echo "$k $l" >>"$dir/kills.txt"
		done=$((done + 1))
		note "kill $i: broker $l" >&2
		sleep "$down"
		$S start "$cfg" "$l" >/dev/null
	done
	echo "$done"
}

# Stops a background loadgen now: SIGTERM, then SIGKILL if it hasn't
# exited within 2 s. (On SIGTERM it finishes the batches in flight, which
# can take up to its 10 s client timeout if the cluster is going away too.)
stop_load_now() {
	[ -n "$LGPID" ] || return 0
	kill "$LGPID" 2>/dev/null
	local i
	for i in $(seq 20); do
		kill -0 "$LGPID" 2>/dev/null || return 0
		sleep 0.1
	done
	kill -9 "$LGPID" 2>/dev/null
}

# Stops the load and the cluster on any exit, so an interrupted experiment
# leaves nothing running.
cleanup_on_exit() { # CONFIG
	CLEANUP_CFG=$1
	trap 'stop_load_now; $S stop "$CLEANUP_CFG" > /dev/null 2>&1' EXIT
	trap 'exit 130' INT TERM
}
