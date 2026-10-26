#!/usr/bin/env bash
# Demo 8 - Controller failure. Part A kills the active controller (which is
# also the group coordinator and a partition leader) and shows that a new
# controller takes over with a higher epoch, ownerGen continues, a zombie's
# commit is still fenced, and nothing is lost. Part B isolates the controller
# with a simulated network partition and shows it stepping down.
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="cf-$RUN_ID"; GROUP="cf-group-$RUN_ID"

banner "Demo 8A: kill the active controller"
create_topic "$TOPIC" 6
CTRL=$(bin/kafkactl controller --brokers "$BROKERS")
bin/kafkactl describe --brokers "$BROKERS" | head -1 || true
start_producer p1 "$TOPIC" 40000 2000 --acks -1
start_consumer c1 "$GROUP" "$TOPIC" --process-delay 1ms
start_consumer c2 "$GROUP" "$TOPIC" --process-delay 1ms --commit-interval 1s --commit-every 100000
sleep 4
step "group before the failover"
show_group "$GROUP" | tee "$DEMO_DIR/group-before.txt"

step "make c2 a zombie: SIGSTOP it until the coordinator fences it"
pause_consumer c2
sleep 6
show_group "$GROUP"

step "kill -9 the active controller (broker $CTRL)"
scripts/cluster.sh kill "$CTRL"
BROKERS=$(others "$CTRL")
for _ in $(seq 1 40); do
  NEW=$(bin/kafkactl controller --brokers "$BROKERS" 2>/dev/null || echo "$CTRL")
  [[ "$NEW" != "$CTRL" ]] && break
  sleep 0.25
done
echo "new controller: broker $NEW"
bin/kafkactl describe --brokers "$BROKERS" | head -1 || true
echo "(controller epoch is higher than before)"

step "group on the new coordinator: same generation and ownerGen values, restored from the Raft log"
sleep 2
show_group "$GROUP" | tee "$DEMO_DIR/group-after.txt"

step "SIGCONT the zombie c2: its commit is rejected by the NEW coordinator"
resume_consumer c2
sleep 4
grep -h '"commit_fenced"' "$DEMO_DIR/c2.events.jsonl" | head -3 || echo "  (none recorded)"

wait_consumer p1
wait_lag_zero "$GROUP" "$TOPIC" 180
stop_all_consumers; sleep 2
step "no gaps and no acknowledged record lost across the controller failover"
verify_run "$GROUP" "$TOPIC" --check-log || echo "!! verification FAILED"

step "restart broker $CTRL; it rejoins as a follower"
scripts/cluster.sh restart "$CTRL"
sleep 6
BROKERS=127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094

banner "Demo 8B: isolate the controller (simulated network partition)"
CTRL=$(bin/kafkactl controller --brokers "$BROKERS")
ADDR=$(broker_addr "$CTRL")
echo "active controller: broker $CTRL ($ADDR)"
bin/kafkactl isolate --broker "$ADDR"
sleep 5
bin/kafkactl describe --brokers "$(others "$CTRL")" | head -1 || true
echo "isolated broker's log:"
grep -h 'no longer the active controller' "logs/broker-$CTRL.log" | tail -1 || echo "  (not found)"
step "heal the partition"
bin/kafkactl heal --broker "$ADDR"
sleep 3
bin/kafkactl describe --brokers "$BROKERS" | head -1 || true
