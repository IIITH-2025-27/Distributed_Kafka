#!/usr/bin/env bash
# Demo 1 - Join: start 1 consumer on 6 partitions, add consumers 2 and 3, and
# show the partitions spread evenly (6 -> 3/3 -> 2/2/2).
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="join-$RUN_ID"; GROUP="join-group-$RUN_ID"

banner "Demo 1: consumers joining a group"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 30000 2000

step "consumer c1 joins: it should own all 6 partitions"
start_consumer c1 "$GROUP" "$TOPIC" --process-delay 1ms
sleep 3; show_group "$GROUP"

step "consumer c2 joins: partitions split 3/3"
start_consumer c2 "$GROUP" "$TOPIC" --process-delay 1ms
sleep 3; show_group "$GROUP"

step "consumer c3 joins: partitions split 2/2/2 (sticky assignor moves as few as possible)"
start_consumer c3 "$GROUP" "$TOPIC" --process-delay 1ms
sleep 3; show_group "$GROUP"

step "waiting for the producer to finish and the backlog to drain"
wait_consumer p1
wait_lag_zero "$GROUP" "$TOPIC"
stop_all_consumers; sleep 2
verify_run "$GROUP" "$TOPIC"
