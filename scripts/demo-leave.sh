#!/usr/bin/env bash
# Demo 2 - Graceful leave: stop one consumer with LeaveGroup and show its
# partitions reassigned quickly (target: under 1 s).
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="leave-$RUN_ID"; GROUP="leave-group-$RUN_ID"

banner "Demo 2: graceful leave"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 30000 2000
for c in c1 c2 c3; do start_consumer "$c" "$GROUP" "$TOPIC" --process-delay 1ms; done
sleep 4; show_group "$GROUP"

step "c3 receives SIGTERM: it commits its processed offsets and calls LeaveGroup"
stop_consumer c3; wait_consumer c3
sleep 1; show_group "$GROUP"
echo "(see 'last rebalance ... took N ms' above: the reassignment after a graceful leave)"

wait_consumer p1
wait_lag_zero "$GROUP" "$TOPIC"
stop_all_consumers; sleep 2
verify_run "$GROUP" "$TOPIC"
