#!/usr/bin/env bash
# Demo 5 - Duplicate delivery: crash a consumer between processing and
# commit, and show the uncommitted batch redelivered to the new owner with
# zero skipped events.
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="dup-$RUN_ID"; GROUP="dup-group-$RUN_ID"
CRASH_AT=${CRASH_AT:-2500}

banner "Demo 5: duplicate delivery after a crash between process and commit"
create_topic "$TOPIC" 6
step "produce 10000 records"
bin/producer --brokers "$BROKERS" --topic "$TOPIC" --count 10000 --id p1 --out "$DEMO_DIR/p1.acked.jsonl" >"$DEMO_DIR/p1.log"
tail -8 "$DEMO_DIR/p1.log"

step "c1 commits every 1000 records and crashes right after processing record #$CRASH_AT (before committing it)"
start_consumer c1 "$GROUP" "$TOPIC" --process-delay 200us --commit-every 1000 --commit-interval 10s \
  --crash-after-process "$CRASH_AT"
wait_consumer c1
grep -h '"crash_injected"' "$DEMO_DIR/c1.events.jsonl" || echo "  (crash event not found)"
show_group "$GROUP"

step "c2 joins and takes over from the last committed offsets"
start_consumer c2 "$GROUP" "$TOPIC" --process-delay 200us
wait_lag_zero "$GROUP" "$TOPIC"
stop_all_consumers; sleep 2
verify_run "$GROUP" "$TOPIC"
echo "(expect duplicates > 0: records c1 processed after its last commit; gaps must be 0)"
