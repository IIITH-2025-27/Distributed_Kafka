#!/usr/bin/env bash
# Demo 6 - Backpressure: a slow consumer and fast producers. Shows deliveries
# capped at max.unacked and producers throttled (ERR_BACKPRESSURE) once the
# broker append queue fills.
#
# Restarts the cluster with a slow simulated disk and a tiny append queue,
# then restarts it again with normal settings at the end.
source "$(dirname "$0")/lib.sh"
TOPIC="bp-$RUN_ID"; GROUP="bp-group-$RUN_ID"
MAX_UNACKED=20

banner "Demo 6: bounded queues and backpressure"
step "restarting brokers with --append-delay 3ms --append-queue-size 2"
scripts/cluster.sh stop; sleep 2
BROKER_ARGS="--append-delay 3ms --append-queue-size 2" scripts/cluster.sh start
require_cluster
create_topic "$TOPIC" 3

step "slow consumer: 20ms per record, max.unacked=$MAX_UNACKED, rare commits"
start_consumer c1 "$GROUP" "$TOPIC" --process-delay 20ms --max-unacked $MAX_UNACKED \
  --commit-interval 2s --commit-every 1000000

step "4 producers sending as fast as possible"
for p in p1 p2 p3 p4; do start_producer "$p" "$TOPIC" 3000 0 --batch 20; done
for p in p1 p2 p3 p4; do wait_consumer "$p"; done

step "producer summaries (backpressure_events > 0 means the producer was throttled)"
for p in p1 p2 p3 p4; do grep -E '"(acked|failed|backpressure_events|throughput_msgs_s)"' "$DEMO_DIR/$p.log" | tr -d '\n' || true; echo; done
echo "broker-side rejections:"
for i in 0 1 2; do curl -s "http://127.0.0.1:808$i/metrics" | grep -E '"backpressure_rejections"' || true; done

step "consumer deliveries in flight per partition never exceed max.unacked=$MAX_UNACKED"
python3 - "$DEMO_DIR/c1.events.jsonl" <<'PY'
import json, sys
mx = 0
for line in open(sys.argv[1]):
    try: e = json.loads(line)
    except ValueError: continue
    if e.get("type") == "lag": mx = max(mx, e.get("unacked_max", 0))
print(f"max delivered-but-uncommitted records seen: {mx}")
PY

stop_all_consumers
step "restarting brokers with normal settings"
scripts/cluster.sh stop; sleep 2; scripts/cluster.sh start
