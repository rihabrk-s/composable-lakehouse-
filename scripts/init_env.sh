#!/usr/bin/env bash
# Creates .env from .env.example with random secrets. In an existing .env, only
# settings that are missing are added; nothing is changed.
set -euo pipefail
cd "$(dirname "$0")/.."

random_hex() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

fill() { # replaces the placeholder of one line
  case "$1" in
    AIRFLOW_FERNET_KEY=*) echo "AIRFLOW_FERNET_KEY=$(head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '\n')" ;;
    AIRFLOW_UID=*) if [[ "$(uname)" == Linux && "$(id -u)" != 0 ]]; then echo "AIRFLOW_UID=$(id -u)"; else echo "$1"; fi ;;
    *=CHANGE_ME) echo "${1%%=*}=$(random_hex)" ;;
    *) echo "$1" ;;
  esac
}

umask 077
if [[ ! -e .env ]]; then
  while IFS= read -r line; do fill "$line"; done < .env.example > .env
  echo "Created .env with random secrets."
  exit 0
fi

added=()
while IFS= read -r line; do
  [[ "$line" =~ ^([A-Z_]+)= ]] || continue
  name="${BASH_REMATCH[1]}"
  grep -q "^${name}=" .env && continue
  [[ -z "$(tail -c 1 .env)" ]] || echo >> .env
  fill "$line" >> .env
  added+=("$name")
done < .env.example
if (( ${#added[@]} )); then echo "Added to .env: ${added[*]}"; else echo ".env is complete; nothing changed."; fi
