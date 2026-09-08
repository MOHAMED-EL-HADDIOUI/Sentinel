# Flink assets

- `Dockerfile` — job image (`flink:1.19-scala_2.12` + `workers/flink-jobs/job.py`).
- `jobmanager.yaml` / `taskmanager.yaml` — K8s deployments.
- `checkpoint-pvc.yaml` — checkpoint/savepoint volume.
- `ha-config.yaml` — HA ConfigMap (K8s backend; needs Hadoop/ZK only if you
  switch `high-availability` to `zookeeper`).
- `submit.sh` — submit with savepoint + restart-strategy flags.

Local = mock/test: `workers/flink-jobs/job.py` is validated by py_compile +
job-graph shape test only; no cluster needed. Real = cluster: build the image,
apply PVC + HA config, deploy JM/TM, run `submit.sh` (set `SAVEPOINT=` to
resume).
