#!/usr/bin/env bash
# Demo 9 - Measurements: rebalance time and backlog drain rate across
# consumer counts and failure types. Appends rows to experiments/results.csv
# and draws the graphs with scripts/plot.py.
#
#   CONSUMERS="2 3 4 6" FAILURES="join leave crash pause" REPEAT=3 scripts/run-experiments.sh
set -euo pipefail
cd "$(dirname "$0")/.."

CONSUMERS=${CONSUMERS:-"2 3 4 6"}
FAILURES=${FAILURES:-"join leave crash pause"}
REPEAT=${REPEAT:-3}
BACKLOG=${BACKLOG:-30000}
SESSION=${SESSION:-3s}
MAX_UNACKED=${MAX_UNACKED:-100}
RESULTS=${RESULTS:-experiments/results.csv}

[[ -x bin/bench ]] || { echo "run 'make build' first"; exit 1; }
bin/kafkactl describe >/dev/null 2>&1 || { echo "start the cluster first: scripts/cluster.sh start"; exit 1; }

for failure in $FAILURES; do
  for n in $CONSUMERS; do
    for r in $(seq 1 "$REPEAT"); do
      echo "=== failure=$failure consumers=$n run=$r ==="
      bin/bench --failure "$failure" --consumers "$n" --backlog "$BACKLOG" \
        --session-timeout "$SESSION" --max-unacked "$MAX_UNACKED" --results "$RESULTS" ||
        echo "!! run failed (failure=$failure consumers=$n run=$r)"
    done
  done
done

echo "results: $RESULTS"
if python3 -c "import pandas, matplotlib" 2>/dev/null; then
  python3 scripts/plot.py "$RESULTS"
else
  echo "install pandas and matplotlib to draw graphs: pip install pandas matplotlib"
fi
