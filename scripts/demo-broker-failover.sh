#!/usr/bin/env bash
# Demo 7 - Broker failure: kill a partition leader, show the new leader
# elected from the ISR, and show no acknowledged event lost.
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="bf-$RUN_ID"; GROUP="bf-group-$RUN_ID"

banner "Demo 7: partition leader failure"
create_topic "$TOPIC" 6
bin/kafkactl describe --brokers "$BROKERS" --topic "$TOPIC"
CTRL=$(bin/kafkactl controller --brokers "$BROKERS")
# Pick a broker that leads a partition but is not the controller (Demo 8
# covers the controller).
VICTIM=""
for p in 0 1 2 3 4 5; do
  l=$(bin/kafkactl leader --brokers "$BROKERS" --topic "$TOPIC" --partition "$p")
  if [[ "$l" != "$CTRL" ]]; then VICTIM=$l; break; fi
done
echo "controller is broker $CTRL; will kill broker $VICTIM"

start_producer p1 "$TOPIC" 20000 2000 --acks -1
start_consumer c1 "$GROUP" "$TOPIC"
sleep 3

step "kill -9 broker $VICTIM while producing with acks=all"
scripts/cluster.sh kill "$VICTIM"
sleep 5
bin/kafkactl describe --brokers "$BROKERS" --topic "$TOPIC"
echo "(partitions led by broker $VICTIM have a new leader from the ISR and a higher leader epoch)"

wait_consumer p1
tail -8 "$DEMO_DIR/p1.log"
wait_lag_zero "$GROUP" "$TOPIC"
stop_all_consumers; sleep 2
step "every acknowledged record must still be in the log (lost_acked = 0)"
verify_run "$GROUP" "$TOPIC" --check-log || echo "!! verification FAILED"

step "restart broker $VICTIM: it truncates any divergent tail, catches up and rejoins the ISR"
scripts/cluster.sh restart "$VICTIM"
sleep 8
bin/kafkactl describe --brokers "$BROKERS" --topic "$TOPIC"
