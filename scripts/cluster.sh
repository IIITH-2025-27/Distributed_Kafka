#!/usr/bin/env bash
# Local multi-process cluster: 3 brokers on 127.0.0.1.
#
#   scripts/cluster.sh start            start brokers 0..2 and wait until ready
#   scripts/cluster.sh stop             stop all brokers (SIGTERM)
#   scripts/cluster.sh status           show which brokers are running
#   scripts/cluster.sh kill <id>        kill -9 one broker
#   scripts/cluster.sh restart <id>     start one broker again
#   scripts/cluster.sh pause <id>       SIGSTOP one broker
#   scripts/cluster.sh resume <id>      SIGCONT one broker
#   scripts/cluster.sh clean            stop and delete all data and logs
#
# BROKER_ARGS is passed to every broker (e.g. "--append-delay 3ms").
set -euo pipefail
cd "$(dirname "$0")/.."

N=3
mkdir -p logs run

pid_of() { cat "run/broker-$1.pid" 2>/dev/null || true; }
running() { local p; p=$(pid_of "$1"); [[ -n "$p" ]] && kill -0 "$p" 2>/dev/null; }

start_one() {
  local i=$1
  if running "$i"; then echo "broker $i already running"; return; fi
  # shellcheck disable=SC2086
  nohup bin/broker --config "configs/broker-$i.yaml" ${BROKER_ARGS:-} >>"logs/broker-$i.log" 2>&1 &
  echo $! >"run/broker-$i.pid"
  echo "broker $i started (pid $!, log logs/broker-$i.log)"
}

wait_ready() {
  echo -n "waiting for controller election and __consumer_offsets"
  local out
  for _ in $(seq 1 60); do
    # Capture the output first: piping into `grep -q` under pipefail makes the
    # check fail randomly, because grep exits at the first match and kafkactl
    # then dies of SIGPIPE while still writing (worse as topics accumulate).
    out=$(bin/kafkactl describe 2>/dev/null || true)
    if grep -q "__consumer_offsets" <<<"$out"; then
      echo " ready"
      bin/kafkactl describe | head -5 || true
      return 0
    fi
    echo -n "."
    sleep 0.5
  done
  echo " timed out (see logs/broker-*.log)"
  return 1
}

case "${1:-}" in
  start)
    [[ -x bin/broker ]] || { echo "bin/broker missing: run 'make build' first"; exit 1; }
    for i in $(seq 0 $((N - 1))); do start_one "$i"; done
    wait_ready
    ;;
  stop)
    for i in $(seq 0 $((N - 1))); do
      if running "$i"; then kill -TERM "$(pid_of "$i")" && echo "broker $i stopped"; fi
      rm -f "run/broker-$i.pid"
    done
    ;;
  status)
    for i in $(seq 0 $((N - 1))); do
      if running "$i"; then echo "broker $i: running (pid $(pid_of "$i"))"; else echo "broker $i: down"; fi
    done
    ;;
  kill)
    i=${2:?broker id}
    kill -9 "$(pid_of "$i")" && echo "broker $i killed (SIGKILL)"
    rm -f "run/broker-$i.pid"
    ;;
  restart)
    start_one "${2:?broker id}"
    ;;
  pause)
    kill -STOP "$(pid_of "${2:?broker id}")" && echo "broker $2 paused"
    ;;
  resume)
    kill -CONT "$(pid_of "${2:?broker id}")" && echo "broker $2 resumed"
    ;;
  clean)
    "$0" stop || true
    sleep 1
    rm -rf data logs run
    echo "data and logs removed"
    ;;
  *)
    sed -n '2,13p' "$0"
    exit 2
    ;;
esac
