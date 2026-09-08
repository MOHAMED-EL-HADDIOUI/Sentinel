# Cloud integration

Code (`services/cloud/plugins.py`) is intentionally unchanged: providers are
lazy HTTP clients with real auth structure (AWS SigV4 stdlib, Azure/GCP bearer
tokens). This doc defines the hardening contract operators and future code
changes must honor.

## Credential abstraction

| Provider | Env vars | IAM / workload identity (preferred in prod) |
|---|---|---|
| AWS | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` | IRSA / EKS Pod Identity; never bake keys into images |
| Azure | `AZURE_TOKEN`, `AZURE_SUBSCRIPTION_ID` | Managed Identity / workload identity federation |
| GCP | `GCP_TOKEN`, `GCP_PROJECT` | Workload Identity Federation / GKE metadata server |

Rules: credentials come from env or the platform identity endpoint only; no
config-file secrets; rotate via the platform (no in-app caching past token
expiry); validate at startup with a cheap read-only call and fail fast with
`AuthError`.

## Validation

- Missing/empty credential → `AuthError` naming the exact env var.
- Wrong region/project/subscription → provider SDK/HTTP 4xx surfaces as error;
  do not retry 4xx except 429.
- Unknown provider name → `UnknownProvider`.

## Timeouts / retry / rate-limit / pagination / circuit-breaker

- Timeout: 10s per request (see `_post_query`/httpx `Client(timeout=10.0)`).
- Retry: exponential backoff on 429/5xx (max 3 retries); no retry on other 4xx.
- Rate-limit: honor `Retry-After`; cap list calls to one page per reconcile loop.
- Pagination: follow `nextLink`/`NextToken` until empty; bound total items per
  sync (default 1000) to protect the incident pipeline.
- Circuit-breaker: after 5 consecutive failures open the breaker for 60s and
  return cached/degraded health (`healthy: None`) instead of blocking ingest.

## Role-assumption examples

```bash
# AWS: assume a read-only role (IRSA preferred; static keys for local only)
export AWS_REGION=us-east-1
aws sts assume-role --role-arn arn:aws:iam::123456789012:role/sentinel-read \
  --role-session-name sentinel-local
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_SESSION_TOKEN=...

# Azure: managed identity (prod) vs. local token
az login --identity  # prod on Azure VM/AKS
export AZURE_TOKEN="$(az account get-access-token --query accessToken -o tsv)"
export AZURE_SUBSCRIPTION_ID="..."

# GCP: workload identity (prod) vs. local token
export GCP_TOKEN="$(gcloud auth print-access-token)"
export GCP_PROJECT="my-project"
```
