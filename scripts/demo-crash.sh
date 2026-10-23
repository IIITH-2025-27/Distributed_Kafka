#!/usr/bin/env bash
# Demo 3 - Failure: kill -9 a consumer, show the session timeout, the
# rebalance, and the new owner resuming from the committed offset.
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="crash-$RUN_ID"; GROUP="crash-group-$RUN_ID"

banner "Demo 3: consumer crash (kill -9)"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 30000 2000
for c in c1 c2 c3; do start_consumer "$c" "$GROUP" "$TOPIC" --process-delay 1ms; done
sleep 4; show_group "$GROUP"

step "kill -9 c3: no LeaveGroup, heartbeats just stop"
kill_consumer c3
sleep 1; show_group "$GROUP"
echo "(c3 is still a member: the coordinator has not detected the failure yet)"

step "waiting for session.timeout ($SESSION) to expire"
sleep 4; show_group "$GROUP"
echo "(c3 removed; its partitions now have new owners with a higher ownerGen)"

step "new owners resume from c3's last committed offsets"
grep '"type":"assigned"' "$DEMO_DIR"/c1.events.jsonl "$DEMO_DIR"/c2.events.jsonl | tail -2 || true

wait_consumer p1
wait_lag_zero "$GROUP" "$TOPIC"
stop_all_consumers; sleep 2
verify_run "$GROUP" "$TOPIC"
echo "(duplicates here are records c3 processed but had not committed before it died)"
