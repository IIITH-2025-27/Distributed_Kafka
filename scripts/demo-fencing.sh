#!/usr/bin/env bash
# Demo 4 - Fencing: pause a consumer (SIGSTOP) past the session timeout, let a
# rebalance happen, resume it (SIGCONT), and show its commit rejected with
# ERR_FENCED.
source "$(dirname "$0")/lib.sh"
require_cluster
TOPIC="fence-$RUN_ID"; GROUP="fence-group-$RUN_ID"

banner "Demo 4: fencing a zombie consumer"
create_topic "$TOPIC" 6
start_producer p1 "$TOPIC" 40000 2000
start_consumer c1 "$GROUP" "$TOPIC" --process-delay 1ms
start_consumer c2 "$GROUP" "$TOPIC" --process-delay 1ms --commit-interval 1s --commit-every 100000
sleep 4; show_group "$GROUP"

step "SIGSTOP c2 (a long GC pause / frozen VM). It holds processed but uncommitted records."
pause_consumer c2
sleep 6
show_group "$GROUP"
echo "(c2 expired; c1 owns all partitions; ownerGen of c2's old partitions went up)"

step "SIGCONT c2: it wakes up and tries to commit with its old ownerGen"
resume_consumer c2
sleep 3
echo "c2's commit attempts:"
grep -h '"commit_fenced"' "$DEMO_DIR/c2.events.jsonl" | head -5 || echo "  (none recorded)"
grep -h 'ERR_FENCED' "$DEMO_DIR/c2.log" | head -3 || true
echo "broker-side fenced commit counter:"
for i in 0 1 2; do curl -s "http://127.0.0.1:808$i/metrics" | grep -E '"fenced_commits"' || true; done

step "c2 rejoins as a new member and gets partitions again"
sleep 2; show_group "$GROUP"

wait_consumer p1
wait_lag_zero "$GROUP" "$TOPIC"
stop_all_consumers; sleep 2
verify_run "$GROUP" "$TOPIC"
