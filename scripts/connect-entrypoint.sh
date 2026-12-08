#!/usr/bin/env bash
set -euo pipefail

echo "Installing JDBC connector (if missing) ..."
if [ ! -d /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc ]; then
  confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.0.1
fi

echo "Starting Kafka Connect ..."
/etc/confluent/docker/run &
connect_pid=$!

cleanup() {
  kill "$connect_pid" 2>/dev/null || true
}
trap cleanup EXIT

export CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
export CONNECTORS_DIR="${CONNECTORS_DIR:-/tmp/connectors}"

echo "Registering connectors once Connect REST is ready ..."
if /tmp/scripts/register-connectors.sh; then
  echo "Connectors registered."
else
  echo "WARNING: connector registration failed; Connect is still running." >&2
fi

wait "$connect_pid"
