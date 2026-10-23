# Shared helpers for the demo scripts. Source it; do not run it.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

BROKERS=${BROKERS:-127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094}
SESSION=${SESSION:-3s}
RUN_ID=$(date +%s)
DEMO_DIR="experiments/raw/$(basename "$0" .sh)-$RUN_ID"
mkdir -p "$DEMO_DIR" run logs

bold=$(tput bold 2>/dev/null || true)
reset=$(tput sgr0 2>/dev/null || true)

banner() { echo; echo "${bold}=== $* ===${reset}"; }
step() { echo; echo "${bold}--> $*${reset}"; }

require_cluster() {
  [[ -x bin/kafkactl ]] || { echo "binaries missing: run 'make build'"; exit 1; }
  bin/kafkactl describe --brokers "$BROKERS" >/dev/null 2>&1 ||
    { echo "cluster not reachable: run 'scripts/cluster.sh start'"; exit 1; }
}

broker_addr() { echo "127.0.0.1:$((9092 + $1))"; }

# others ID: comma-separated addresses of every broker except ID
others() {
  local out="" i
  for i in 0 1 2; do
    if [[ "$i" != "$1" ]]; then out+="$(broker_addr "$i"),"; fi
  done
  echo "${out%,}"
}

create_topic() { # name [partitions]
  bin/kafkactl create-topic --brokers "$BROKERS" --name "$1" --partitions "${2:-6}" --rf 3
}

# start_consumer NAME GROUP TOPIC [extra consumer flags...]
start_consumer() {
  local name=$1 group=$2 topic=$3
  shift 3
  bin/consumer --brokers "$BROKERS" --group "$group" --topic "$topic" --name "$name" \
    --session-timeout "$SESSION" \
    --out "$DEMO_DIR/$name.consumed.jsonl" --events "$DEMO_DIR/$name.events.jsonl" "$@" \
    >"$DEMO_DIR/$name.log" 2>&1 &
  echo $! >"run/$name.pid"
  echo "started $name (pid $!)"
}

consumer_pid() { cat "run/$1.pid"; }
stop_consumer() { kill -TERM "$(consumer_pid "$1")" 2>/dev/null || true; }
kill_consumer() { kill -9 "$(consumer_pid "$1")" 2>/dev/null || true; }
pause_consumer() { kill -STOP "$(consumer_pid "$1")"; }
resume_consumer() { kill -CONT "$(consumer_pid "$1")"; }
wait_consumer() { local p; p=$(consumer_pid "$1"); while kill -0 "$p" 2>/dev/null; do sleep 0.2; done; }

# start_producer NAME TOPIC COUNT RATE [extra producer flags...]
start_producer() {
  local name=$1 topic=$2 count=$3 rate=$4
  shift 4
  bin/producer --brokers "$BROKERS" --topic "$topic" --count "$count" --rate "$rate" --id "$name" \
    --out "$DEMO_DIR/$name.acked.jsonl" "$@" >"$DEMO_DIR/$name.log" 2>&1 &
  echo $! >"run/$name.pid"
  echo "started producer $name (pid $!, $count records at ${rate}/s)"
}

show_group() { bin/kafkactl group --brokers "$BROKERS" --group "$1"; }

wait_lag_zero() { # group topic [timeout seconds]
  local deadline=$((SECONDS + ${3:-120})) lag
  while ((SECONDS < deadline)); do
    lag=$(bin/kafkactl lag --brokers "$BROKERS" --group "$1" --topic "$2" 2>/dev/null || echo "?")
    if [[ "$lag" == "0" ]]; then echo "lag is 0"; return 0; fi
    sleep 0.5
  done
  echo "lag did not reach 0 (last: $lag)"
  return 1
}

stop_all_consumers() {
  for f in run/*.pid; do
    [[ -e "$f" ]] || continue
    case "$f" in run/broker-*) continue ;; esac
    kill -CONT "$(cat "$f")" 2>/dev/null || true
    kill -TERM "$(cat "$f")" 2>/dev/null || true
    rm -f "$f"
  done
}
trap stop_all_consumers EXIT

verify_run() { # group topic [extra verifier flags]
  local group=$1 topic=$2
  shift 2
  step "verifier: produced vs consumed (gaps must be 0)"
  bin/verifier --brokers "$BROKERS" --group "$group" --topic "$topic" \
    --produced "$DEMO_DIR/*.acked.jsonl" --consumed "$DEMO_DIR/*.consumed.jsonl" "$@"
}
