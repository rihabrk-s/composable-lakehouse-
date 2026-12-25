#!/usr/bin/env bash
# Creates .env from .env.example with random secrets. Keeps an existing .env.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -e .env ]]; then
  echo ".env already exists; nothing changed."
  exit 0
fi

random_hex() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

umask 077
while IFS= read -r line; do
  case "$line" in
    AIRFLOW_FERNET_KEY=*) echo "AIRFLOW_FERNET_KEY=$(head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '\n')" ;;
    AIRFLOW_UID=*) if [[ "$(uname)" == Linux && "$(id -u)" != 0 ]]; then echo "AIRFLOW_UID=$(id -u)"; else echo "$line"; fi ;;
    *=CHANGE_ME) echo "${line%%=*}=$(random_hex)" ;;
    *) echo "$line" ;;
  esac
done < .env.example > .env
echo "Created .env with random secrets."
