<div align="center">

<img src="docs/assets/logo.svg" width="160" alt="Sentinel logo" />

# 🛰️ SENTINEL

### Autonomous AI Infrastructure & Observability Platform

*Telemetry → Topology → Causality → Evidence → AI Reasoning → Safe Automation*

[![tests](https://img.shields.io/badge/tests-143%20passing-brightgreen?style=for-the-badge)](tests/unit)
[![golden](https://img.shields.io/badge/golden%20top--1-0.90-blue?style=for-the-badge)](tests/scenarios/golden20.py)
[![hallucination](https://img.shields.io/badge/hallucination-0.0-success?style=for-the-badge)](docs/final-production-readiness.md)
[![stack](https://img.shields.io/badge/Rust%20%C2%B7%20Go%20%C2%B7%20Python%20%C2%B7%20Next.js-11161f?style=for-the-badge)](docker-compose.yml)
[![kafka](https://img.shields.io/badge/Kafka%20%C2%B7%20ClickHouse%20%C2%B7%20Flink-231f20?style=for-the-badge)](deploy/clickhouse/schema.sql)

[🚀 Quickstart](#-quickstart) · [📖 Docs](#-documentation) · [🏗️ Architecture](#️-architecture) · [📊 Benchmarks](#-measured-performance) · [👤 Author](#-author)

</div>

---

## ✨ What is Sentinel?

Sentinel watches your distributed system, figures out **what is happening**,
proves **why it is happening**, and executes the **safest fix** — with evidence,
policy gates, and verification. Not a dashboard. An **AI SRE engineer**:

```text
Checkout is DEGRADED — 3 incidents · 2 SLOs burning

Critical: checkout production · root-cause confidence 91%
Likely cause: checkout-v2 deployment
Evidence: CPU +84% · p99 +173% · DB conns +57% · 5xx +19%
Recommended: rollback checkout-v2 (risk: HIGH, approval required)

[Simulate] [Request Approval] [Rollback]
```

## 🧠 How it answers incidents

> ❓ *What is happening?* → 🔍 *Why?* → 🧾 *What proves it?* →
> 🔮 *What if we change X?* → 🛡️ *Safest action?* → ✅ *Did it actually work?*

## 🏗️ Architecture

```text
CLOUD / K8s / APPS ──▶ OTLP + eBPF ──▶ 🦀 RUST INGEST ──▶ KAFKA
                                                        ├─▶ Flink ──▶ Features
                                                        └─▶ Storage (ClickHouse + PG + Redis)
                                     ML Detection + Topology ──▶ Correlation ──▶ Incident
                                     ──▶ RCA + counterfactuals ──▶ AI Investigator (FSM)
                                     ──▶ Remediation plan ──▶ Policy ──▶ Approval / Auto
                                     ──▶ Execute ──▶ Verify ──▶ Learn + Postmortem
```

| Plane | Tech |
|---|---|
| 🌊 Data | Rust · OTLP · Kafka · Flink · ClickHouse · Redis |
| 🎛️ Control | Go controllers · policy engine · RBAC + tenant isolation |
| 🤖 AI | 11 specialized agents · model gateway (ladder + budgets + circuit breaker) · RAG |
| 🖥️ UI | Next.js 14 · 22 routes · SSE realtime |

## 🚀 Quickstart

```powershell
docker compose up -d kafka redis postgres clickhouse   # infra
python -m pip install -r requirements.txt
python scripts/bootstrap.py
docker compose up -d api-gateway anomaly-engine        # services
npm --prefix apps/web install; npm --prefix apps/web run dev
```

| Service | URL |
|---|---|
| UI | http://localhost:3000 |
| API + docs | http://localhost:8080 / `/docs` |
| OTLP gRPC / HTTP | `:4317` / `:4318` |
| Kafka · ClickHouse · Postgres · Redis | `:9092` · `:8123` · `:5432` · `:6379` |

```powershell
make test       # 143 unit tests
make load-test  # stress engine → machine-readable JSON
make chaos-test # fault-injection suite
make demo       # one-command live incident scenario
```

## 📊 Measured performance

| Check | Result |
|---|---|
| Unit tests | **143 passing** |
| Golden incidents | top-1 **0.90** · top-3 **1.00** · hallucination **0.0** |
| Detection | **153 req/s** warm (25× via model cache) |
| Security suite | 25 tests · 4 real vulns found **and fixed** |
| Live paths | HTTP→Rust→Kafka→consumed · CH/PG/Redis roundtrips · containerized gateway + anomaly |

Honest labels only: `LIVE VERIFIED · INTEGRATION VERIFIED · MOCK VERIFIED · ENVIRONMENT BLOCKED` — see the [readiness report](docs/final-production-readiness.md).

## 🔐 Security first

Tenant isolation · RBAC · JWT (tamper/expiry rejected, prod fail-closed) ·
prompt-injection quarantine · secret scrubbing · audit trail · approval-gated
critical actions · rate limits with `Retry-After` · per-channel notify isolation.

## 📖 Documentation

| Doc | Content |
|---|---|
| [final-production-readiness.md](docs/final-production-readiness.md) | Capability matrix + evidence |
| [production-readiness-report.md](docs/production-readiness-report.md) | Phase-1 audit |
| [performance-report.md](docs/performance-report.md) | Measured baselines + bottlenecks |
| [api.md](docs/api.md) · [local-setup.md](docs/local-setup.md) | Endpoints · setup |
| [kafka-topics.md](docs/kafka-topics.md) · [sharded-ingestion.md](docs/sharded-ingestion.md) | Streaming design |
| [distributed-state.md](docs/distributed-state.md) · [internal-slos.md](docs/internal-slos.md) · [disaster-recovery.md](docs/disaster-recovery.md) · [cloud-integration.md](docs/cloud-integration.md) | Ops |
| [runbooks/](docs/runbooks/) | 14 operational runbooks |

## 👤 Author

<div align="center">

**Mohamed El Haddioui**

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-0A66C2?style=for-the-badge&logo=linkedin)](https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/)
[![Email](https://img.shields.io/badge/Email-Contact-EA4335?style=for-the-badge&logo=gmail&logoColor=white)](mailto:mohamedelhaddioui99@gmail.com)
[![Portfolio](https://img.shields.io/badge/Portfolio-Visit-11161f?style=for-the-badge&logo=vercel)](https://mohamedelhaddioui.netlify.app/)

📧 mohamedelhaddioui99@gmail.com · 💼 [LinkedIn](https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/) · 🌐 [Portfolio](https://mohamedelhaddioui.netlify.app/)

</div>
