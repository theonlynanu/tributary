#!/usr/bin/env bash
#
# Runs every experiment in turn, then makes the tables and figures.
#
#   experiments/run_all.sh            the full set, as reported (~50 min on Khoury)
#   experiments/run_all.sh --quick    every experiment, cut short (~6 min): a check
#                                     that everything runs, not numbers to report
#
# The full run writes experiments/results/*.csv and docs/figures/, replacing
# the committed results. --quick writes experiments/results-quick/ (CSVs,
# tables and figures) and leaves the committed results alone. Either way,
# RESULTS=DIR puts the CSVs somewhere else.
#
# Configs: SINGLE_CONFIG (default config/single.conf) for crash.sh, and
# CLUSTER_CONFIG (default config/cluster.conf) for the rest; e.g.
# CLUSTER_CONFIG=config/local.conf runs everything on one machine.
#
# Each experiment's output goes to the terminal and to RESULTS/run_all.log.
# Stops at the first experiment that fails to run (a failed check inside
# one is recorded in its CSV, not fatal).

set -u -o pipefail # a pipeline fails if the experiment did, not just tee
cd "$(dirname "$0")/.." || exit 2

FIGURES=docs/figures
if [ "${1:-}" = --quick ]; then
	export RESULTS=${RESULTS:-experiments/results-quick}
	FIGURES=$RESULTS/figures
	export TRIALS=2 DURATION=6 REPS=1 KILLS=1 BATCHES=10 PARTITIONS="1 3" SESSIONS="1000 3000"
elif [ $# -gt 0 ]; then
	echo "usage: experiments/run_all.sh [--quick]" >&2
	exit 2
fi
export RESULTS=${RESULTS:-experiments/results}
mkdir -p "$RESULTS"
LOG=$RESULTS/run_all.log
: >"$LOG"

for e in crash ack_levels_throughput partitions ack_levels_durability failover; do
	cfg=${CLUSTER_CONFIG:-config/cluster.conf}
	[ "$e" = crash ] && cfg=${SINGLE_CONFIG:-config/single.conf}
	echo "=== $e on $cfg ($(date +%H:%M:%S))" | tee -a "$LOG"
	if ! "experiments/$e.sh" "$cfg" 2>&1 | tee -a "$LOG"; then
		echo "=== $e did not finish; stopping" | tee -a "$LOG"
		exit 1
	fi
done
echo "=== tables and figures ($(date +%H:%M:%S))" | tee -a "$LOG"
python3 analysis/plot_experiments.py "$RESULTS" "$FIGURES" 2>&1 | tee -a "$LOG"
