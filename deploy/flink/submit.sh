#!/usr/bin/env bash
# Submit the Sentinel Flink job with savepoint + restart-strategy flags.
set -euo pipefail
JM="${JOB_MANAGER:-flink-jobmanager:8081}"
SAVEPOINT_DIR="${SAVEPOINT_DIR:-file:///checkpoints/savepoints}"
SAVEPOINT="${SAVEPOINT:-}"

ARGS=(
  --target kubernetes-application
  -Dkubernetes.cluster-id=sentinel-features
  -Dkubernetes.jobmanager.service-account=flink
  -Dexecution.checkpointing.interval=60s
  -Dexecution.savepoint.path="$SAVEPOINT_DIR"
  -Drestart-strategy=exponential-delay
)

if [ -n "$SAVEPOINT" ]; then
  ARGS+=(--fromSavepoint "$SAVEPOINT")
fi

flink run "${ARGS[@]}" /opt/flink/usrlib/job.py
echo "submitted to $JM (savepoint: ${SAVEPOINT:-none})"
