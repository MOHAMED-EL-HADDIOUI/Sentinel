"""Canonical telemetry model: normalization, partition keys, validation, secret redaction."""
from __future__ import annotations
import hashlib, json, re, time, uuid
from dataclasses import dataclass, field, asdict
SECRET_PATTERNS = [re.compile(p, re.I) for p in [r"api[_-]?key", r"secret", r"passwd|password", r"token", r"aws_secret", r"private[_-]?key", r"bearer"]]
def redact(obj):
    if isinstance(obj, dict):
        return {k: ("***REDACTED***" if any(p.search(k) for p in SECRET_PATTERNS) else redact(v)) for k, v in obj.items()}
    if isinstance(obj, list): return [redact(v) for v in obj]
    if isinstance(obj, str) and len(obj) > 5000: return obj[:5000] + "...[truncated]"
    return obj
@dataclass
class TelemetryEvent:
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    tenant_id: str = "default"
    cluster_id: str = "local"
    service_id: str = "unknown"
    type: str = "LOG"
    timestamp: float = field(default_factory=time.time)
    resource: dict = field(default_factory=dict)
    trace: dict = field(default_factory=dict)
    attributes: dict = field(default_factory=dict)
    payload: dict = field(default_factory=dict)
    severity: str = "INFO"
    source: str = "otel"
    schema_version: str = "v1"
    event_type: str = "telemetry"
    correlation_id: str = ""
    causation_id: str = ""
    version: str = "v1"
    def partition_key(self, strategy="tenant_service"):
        if strategy == "trace" and self.trace.get("trace_id"): return self.trace["trace_id"]
        if strategy == "resource": return f"{self.tenant_id}:{self.cluster_id}:{self.service_id}"
        return f"{self.tenant_id}:{self.service_id}"
    def normalized(self):
        d = asdict(self); d["attributes"] = redact(d["attributes"]); d["payload"] = redact(d["payload"]); return d
    @classmethod
    def from_otlp_log(cls, tenant, body: dict, attrs: dict):
        return cls(tenant_id=tenant, service_id=attrs.get("service.name", "unknown"), type="LOG",
                   attributes=dict(attrs), payload=redact(dict(body)), severity=str(body.get("severity", "INFO")).upper(), source="otlp")
KAFKA_TOPICS = ["telemetry.logs.raw","telemetry.metrics.raw","telemetry.traces.raw","telemetry.logs.normalized","telemetry.metrics.normalized","telemetry.traces.normalized","network.flows","kubernetes.events","deployment.events","cloud.events","features.realtime","anomalies.detected","incidents.created","incidents.updated","ai.investigations","ai.evidence","ai.actions","remediation.proposals","remediation.executions","deadletter.all"]
def fingerprint(service, title, labels: dict) -> str:
    base = service + "|" + title + "|" + json.dumps(labels, sort_keys=True)
    return hashlib.sha256(base.encode()).hexdigest()[:16]
