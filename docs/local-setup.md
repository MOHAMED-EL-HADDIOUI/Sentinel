# Local setup (verified on Windows + Docker Desktop)

```powershell
docker compose up -d kafka redis postgres clickhouse   # infra
python -m pip install -r requirements.txt
python scripts/bootstrap.py                             # pg tables
docker compose up -d api-gateway anomaly-engine         # services
npm --prefix apps/web install; npm --prefix apps/web run dev
```

Ports: UI :3000 · API :8080 · OTLP :4317/:4318 · Kafka :9092 ·
ClickHouse :8123 · Postgres :5432 · Redis :6379 · Anomaly :18081 (host; 8081 in-compose).

Smoke: POST /v1/logs -> telemetry.logs.raw;
POST /v1/detect -> anomaly score; POST /v1/incidents -> incident.
Full suite: python -m pytest tests/unit -q  (34 tests).
Rust: cargo test (services/ingest). Go: go vet ./... (control-plane).
Web: npm run build (apps/web, 22 routes).
