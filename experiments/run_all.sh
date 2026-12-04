#!/usr/bin/env bash
#
# Runs every experiment in turn, then makes the tables and figures.
#
#   experiments/run_all.sh            

set -u -o pipefail  # a pipeline fails if the experiment did, not just tee
cd "$(dirname "$0")/.." || exit 2
mkdir -p experiments/results
LOG=experiments/results/run_all.log
: > "$LOG"

for e in crash ack_levels_throughput ack_levels_durability failover; do
    cfg=${CLUSTER_CONFIG:-config/cluster.conf}
    [ "$e" = e1_crash ] && cfg=${SINGLE_CONFIG:-config/single.conf}
    echo "=== $e on $cfg ($(date +%H:%M:%S))" | tee -a "$LOG"
    if ! "experiments/$e.sh" "$cfg" 2>&1 | tee -a "$LOG"; then
        echo "=== $e did not finish; stopping" | tee -a "$LOG"
        exit 1
    fi
done
echo "=== tables and figures ($(date +%H:%M:%S))" | tee -a "$LOG"
python3 analysis/plot_experiments.py 2>&1 | tee -a "$LOG"
