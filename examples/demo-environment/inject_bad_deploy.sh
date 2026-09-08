#!/usr/bin/env bash
# Simulate a bad deploy: checkout starts 500ing + slower responses.
# Requires the demo compose stack to be running (make demo-env-up or
# docker compose -f examples/demo-environment/docker-compose.demo.yml up -d).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.demo.yml"

if ! docker compose -f "$COMPOSE_FILE" ps --status running --services 2>/dev/null | grep -q checkout; then
  echo "WARN: demo compose stack does not look running (checkout not up)." >&2
  echo "WARN: start it first: docker compose -f $COMPOSE_FILE up -d" >&2
fi

export CHECKOUT_LATENCY_MS="${CHECKOUT_LATENCY_MS:-800}"
export CHECKOUT_ERROR_RATE="${CHECKOUT_ERROR_RATE:-0.5}"

echo "inject_bad_deploy: CHECKOUT_LATENCY_MS=$CHECKOUT_LATENCY_MS CHECKOUT_ERROR_RATE=$CHECKOUT_ERROR_RATE"
docker compose -f "$COMPOSE_FILE" up -d checkout
echo "inject_bad_deploy: checkout recreated; ~${CHECKOUT_ERROR_RATE} of /checkout calls now 500 + ${CHECKOUT_LATENCY_MS}ms latency."
echo "recover with: CHECKOUT_LATENCY_MS=50 CHECKOUT_ERROR_RATE=0.0 docker compose -f $COMPOSE_FILE up -d checkout"
