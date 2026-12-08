#!/usr/bin/env bash
set -euo pipefail

COMPOSE="${COMPOSE:-docker compose}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

usage() {
  cat <<EOF
Usage: $0 <command>

Commands:
  kill-worker [service]   kill -9 PID of service (default: feature-worker)
  scale [service] [n]     make scale (default: ledger-service 3)
  kafka-restart           restart kafka broker
  redis-down [seconds]    stop redis, sleep, start (default 45)
  postgres-down [seconds] stop postgres, sleep, start (default 45)

Watch in Grafana Overview (lag, decisions, DLQ) and Prometheus:
  sum by (consumergroup) (kafka_consumergroup_lag)
  sum(rate(txg_events_consumed_total{outcome="dlq"}[1m]))
  sum(rate(txg_events_consumed_total{outcome="infra"}[1m]))
EOF
}

cmd="${1:-}"
case "$cmd" in
  kill-worker)
    svc="${2:-feature-worker}"
    cid="$($COMPOSE ps -q "$svc" | head -1)"
    if [[ -z "$cid" ]]; then echo "no container for $svc"; exit 1; fi
    echo "kill -9 in $svc ($cid)"
    # init: true makes tini PID 1; SIGKILL to the python child is a real crash (docker kill disables restart)
    docker exec "$cid" sh -c 'kill -9 -1' || true
    echo "done $(date -Is); expect restart: unless-stopped to bring it back"
    ;;
  scale)
    svc="${2:-ledger-service}"
    n="${3:-3}"
    echo "scaling $svc to $n"
    make scale "s=$svc" "n=$n"
    echo "done $(date -Is); watch rebalances + lag recovery"
    ;;
  kafka-restart)
    echo "restarting kafka $(date -Is)"
    $COMPOSE restart kafka
    echo "done $(date -Is)"
    ;;
  redis-down)
    secs="${2:-45}"
    echo "stopping redis for ${secs}s $(date -Is)"
    $COMPOSE stop redis
    sleep "$secs"
    $COMPOSE start redis
    echo "redis back $(date -Is); expect outcome=infra then recovery, DLQ≈0"
    ;;
  postgres-down)
    secs="${2:-45}"
    echo "stopping postgres for ${secs}s $(date -Is)"
    $COMPOSE stop postgres
    sleep "$secs"
    $COMPOSE start postgres
    echo "postgres back $(date -Is); expect outcome=infra then recovery, DLQ≈0"
    ;;
  *)
    usage
    exit 1
    ;;
esac
