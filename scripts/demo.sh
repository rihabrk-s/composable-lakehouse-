#!/usr/bin/env bash
# Live demo: shop page, streaming, Trino and Metabase together.
#
#   scripts/demo.sh start       start everything and print the addresses
#   scripts/demo.sh status      memory used by each container
#   scripts/demo.sh stop        stop all containers; the data stays
#   scripts/demo.sh dashboard   create the dashboard again after deleting it
set -euo pipefail
cd "$(dirname "$0")/.."

MIN_MEMORY_GB=9
compose() { docker compose -f docker-compose.yml -f docker-compose.demo.yml "$@"; }

start() {
  scripts/init_env.sh
  local bytes
  bytes="$(docker info --format '{{.MemTotal}}')"
  if (( bytes < MIN_MEMORY_GB * 1000000000 )); then
    echo "Docker has $(( bytes / 1000000000 )) GB of memory; the demo needs about ${MIN_MEMORY_GB}." >&2
    echo "Raise the limit (on Windows: memory= in .wslconfig), then try again." >&2
    exit 1
  fi
  # The shop has its own visitors, and monitoring would not fit next to the demo.
  docker compose --profile '*' stop producer metrics-exporter prometheus grafana

  echo "Starting. The first time, about 2 GB are downloaded (more if the platform was never built)."
  compose --profile streaming up -d --wait streaming airflow-scheduler airflow-dag-processor eshop metabase
  compose up -d serving-setup
  # On a new platform this also starts the first batch, which brings the customers.
  compose exec -T airflow-scheduler airflow dags unpause batch_pipeline > /dev/null

  cat <<TEXT

The demo is running.

  Shop and pipeline   http://localhost:8090
  Metabase            http://localhost:3030   demo@lakehouse.local, password: METABASE_ADMIN_PASSWORD in .env
  Airflow             http://localhost:8080   admin, password: AIRFLOW_ADMIN_PASSWORD in .env

The first live orders need about two minutes to reach the tables.
Stop with: scripts/demo.sh stop
TEXT
}

case "${1:-}" in
  start) start ;;
  status) compose --profile '*' ps -q | xargs -r docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' ;;
  stop) compose --profile '*' stop ;;
  dashboard) compose up -d --force-recreate --no-deps serving-setup ;;
  *) grep '^#   ' "$0" | cut -c 5-; exit 1 ;;
esac
