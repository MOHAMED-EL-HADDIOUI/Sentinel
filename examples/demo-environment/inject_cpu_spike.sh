#!/usr/bin/env bash
# Raise checkout latency (CPU-spike simulation) in the demo stack.
# Requires the demo compose stack to be running (make demo-env-up or
# docker compose -f examples/demo-environment/docker-compose.demo.yml up -d).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.demo.yml"

if ! docker compose -f "$COMPOSE_FILE" ps --status running --services 2>/dev/null | grep -q checkout; then
  echo "WARN: demo compose stack does not look running (checkout not up)." >&2
  echo "WARN: start it first: docker compose -f $COMPOSE_FILE up -d" >&2
fi

export CHECKOUT_LATENCY_MS="${CHECKOUT_LATENCY_MS:-1500}"
export CHECKOUT_ERROR_RATE="${CHECKOUT_ERROR_RATE:-0.0}"

echo "inject_cpu_spike: CHECKOUT_LATENCY_MS=$CHECKOUT_LATENCY_MS CHECKOUT_ERROR_RATE=$CHECKOUT_ERROR_RATE"
docker compose -f "$COMPOSE_FILE" up -d checkout
echo "inject_cpu_spike: checkout recreated; /checkout now sleeps ${CHECKOUT_LATENCY_MS}ms per request."
