#!/usr/bin/env bash
# Starts Postgres + Airflow.
# Inside GitHub Codespaces, Airflow must know its public web address
# (https://<codespace-name>-8080.app.github.dev), otherwise its login page refuses to redirect.
set -e
cd "$(dirname "$0")"

if [ -n "$CODESPACE_NAME" ]; then
  export AIRFLOW_BASE_URL="https://${CODESPACE_NAME}-8080.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-app.github.dev}"
else
  export AIRFLOW_BASE_URL="http://localhost:8080"
fi
echo "Airflow web address: $AIRFLOW_BASE_URL"

# Docker can take a few seconds to be ready when the Codespace boots
for i in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 2; done

docker compose up -d
