#!/usr/bin/env bash
# Throughput benchmark: producer throughput with 3 brokers, replication
# factor 3, for acks=all and acks=1 with 1 and 4 concurrent producer
# processes. Appends rows to experiments/throughput.csv and redraws graphs.
#
#   scripts/bench-throughput.sh                  # default: 300000 records per run
#   COUNT=100000 REPEAT=1 scripts/bench-throughput.sh
#
# Needs a running cluster (scripts/cluster.sh start).
source "$(dirname "$0")/lib.sh"

COUNT=${COUNT:-300000}
VALUE_SIZE=${VALUE_SIZE:-100}
REPEAT=${REPEAT:-3}
RESULTS=${RESULTS:-experiments/throughput.csv}

require_cluster
[[ -f "$RESULTS" ]] || echo "timestamp,acks,producers,records,value_size,throughput_msgs_s,failed,backpressure_events,duplicate_acks" >"$RESULTS"

banner "Throughput: $COUNT records of ~${VALUE_SIZE} B, 6 partitions, replication factor 3"
for acks in -1 1; do
  for n in 1 4; do
    for r in $(seq 1 "$REPEAT"); do
      topic="tput-$RUN_ID-a${acks#-}-p$n-r$r"
      create_topic "$topic" 6 >/dev/null
      per=$((COUNT / n))
      pids=()
      for i in $(seq 1 "$n"); do
        bin/producer --brokers "$BROKERS" --topic "$topic" --count "$per" --acks "$acks" \
          --value-size "$VALUE_SIZE" --keys 10000 --id "tp$i" >"$DEMO_DIR/$topic-$i.log" 2>&1 &
        pids+=($!)
      done
      for p in "${pids[@]}"; do wait "$p" || true; done
      # Producers run concurrently, so their individual rates add up.
      python3 - "$RESULTS" "$acks" "$n" "$COUNT" "$VALUE_SIZE" "$DEMO_DIR/$topic"-*.log <<'PY'
import json, sys, time
results, acks, n, count, size, logs = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6:]
tot = {"throughput_msgs_s": 0.0, "failed": 0, "backpressure_events": 0, "duplicate_acks": 0}
for path in logs:
    text = open(path).read()
    s = json.loads(text[text.rindex("{"):])
    for k in tot:
        tot[k] += s.get(k, 0)
label = "all" if acks == "-1" else acks
print(f"acks={label:3} producers={n}: {tot['throughput_msgs_s']:10.0f} msgs/s  failed={tot['failed']}  "
      f"backpressure={tot['backpressure_events']}  duplicate_acks={tot['duplicate_acks']}")
with open(results, "a") as f:
    f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S')},{label},{n},{count},{size},{tot['throughput_msgs_s']:.1f},"
            f"{tot['failed']},{tot['backpressure_events']},{tot['duplicate_acks']}\n")
PY
    done
  done
done

echo "results: $RESULTS"
if python3 -c "import pandas, matplotlib" 2>/dev/null && [[ -f experiments/results.csv ]]; then
  python3 scripts/plot.py experiments/results.csv >/dev/null && echo "graphs updated in experiments/"
fi
