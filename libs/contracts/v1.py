"""Sentinel service-contract freeze — v1 (Phase 2).

Envelope mapping from ``libs/event-schema/event_envelope.json``
(legacy ``SentinelEventEnvelope``)::

    event_id        -> event_id        (UUID string, unchanged)
    event_type      -> event_type      (now a per-model Literal, unchanged name)
    timestamp       -> timestamp       (ISO-8601 date-time, unchanged)
    tenant_id       -> tenant_id       (unchanged)
    correlation_id  -> correlation_id  (unchanged, default "")
    causation_id    -> causation_id    (unchanged, default "")
    version         -> schema_version  (RENAMED, default "v1")
    payload         -> attributes      (RENAMED free-form object; the ONLY
                                        allowed extension point besides
                                        declared domain fields)
    source          -> folded into model-specific fields (``service``,
                       ``channel``, ``node_id``, ...) or
                       ``attributes["source"]``

Rules:

* Every model carries the full envelope.
* ``model_config = ConfigDict(extra="forbid")`` on the base class, so unknown
  fields are rejected — no silent breakage in either direction.
* The documented ``attributes: dict = {}`` payload field is the only generic
  extension point (it is the legacy ``payload`` object).
* New optional domain fields MUST ship with defaults so old producers that
  omit them still parse (backward compatibility).
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Dict, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

# --------------------------------------------------------------------------
# Shared primitives
# --------------------------------------------------------------------------

SeverityV1 = Literal["info", "warning", "critical"]
"""Severity enum frozen at v1. The documented v1->v2 migration (see
``MIGRATIONS``) extends this with ``"emergency"``."""


class EnvelopeBase(BaseModel):
    """Frozen envelope every v1 contract model must carry.

    ``event_type`` is declared here as ``str`` and narrowed to a per-model
    ``Literal`` in each subclass.
    """

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(description="UUID string (legacy envelope: event_id)")
    event_type: str = Field(description="Per-model literal (legacy envelope: event_type)")
    schema_version: Literal["v1"] = "v1"
    tenant_id: str = Field(description="Owning tenant (legacy envelope: tenant_id)")
    timestamp: datetime = Field(description="ISO-8601 date-time (legacy envelope: timestamp)")
    correlation_id: str = ""
    causation_id: str = ""

    @field_validator("event_id")
    @classmethod
    def _event_id_must_be_uuid(cls, v: str) -> str:
        try:
            uuid.UUID(str(v))
        except (ValueError, AttributeError, TypeError) as exc:
            raise ValueError("event_id must be a UUID string") from exc
        return str(v)


class PayloadMixin(BaseModel):
    """Documented generic payload extension point.

    ``attributes`` is the renamed legacy ``payload`` object. It is the ONLY
    free-form field allowed; anything else undeclared is rejected by
    ``extra="forbid"``.
    """

    attributes: Dict[str, Any] = Field(
        default_factory=dict,
        description="Free-form payload (legacy envelope: payload object)",
    )


# --------------------------------------------------------------------------
# v1 contract models (11)
# --------------------------------------------------------------------------


class TelemetryEvent(EnvelopeBase, PayloadMixin):
    event_type: Literal["telemetry"]  # type: ignore[assignment]
    service: str
    metric: str = ""
    value: float = 0.0


class Anomaly(EnvelopeBase, PayloadMixin):
    event_type: Literal["anomaly"]  # type: ignore[assignment]
    service: str
    score: float = 0.0
    severity: SeverityV1 = "warning"


class Incident(EnvelopeBase, PayloadMixin):
    event_type: Literal["incident"]  # type: ignore[assignment]
    title: str
    severity: SeverityV1 = "warning"
    status: str = "open"


class Evidence(EnvelopeBase, PayloadMixin):
    event_type: Literal["evidence"]  # type: ignore[assignment]
    incident_id: str
    evidence_type: str = "log"
    uri: str = ""


class Investigation(EnvelopeBase, PayloadMixin):
    event_type: Literal["investigation"]  # type: ignore[assignment]
    incident_id: str
    investigator: str = "sre-agent"
    status: str = "open"


class RCA(EnvelopeBase, PayloadMixin):
    event_type: Literal["rca"]  # type: ignore[assignment]
    incident_id: str
    root_cause: str
    confidence: float = 0.0


class Remediation(EnvelopeBase, PayloadMixin):
    event_type: Literal["remediation"]  # type: ignore[assignment]
    incident_id: str
    action: str
    status: str = "proposed"


class AuditEvent(EnvelopeBase, PayloadMixin):
    event_type: Literal["audit"]  # type: ignore[assignment]
    actor: str
    action: str
    target: str = ""


class Notification(EnvelopeBase, PayloadMixin):
    event_type: Literal["notification"]  # type: ignore[assignment]
    channel: str = "slack"
    message: str


class TopologyEvent(EnvelopeBase, PayloadMixin):
    event_type: Literal["topology"]  # type: ignore[assignment]
    node_id: str
    topology_change: str = "node_added"


class ChangeEvent(EnvelopeBase, PayloadMixin):
    event_type: Literal["change"]  # type: ignore[assignment]
    service: str
    change_id: str
    status: str = "started"


# --------------------------------------------------------------------------
# Registry
# --------------------------------------------------------------------------

V1_MODELS: Dict[str, type] = {
    "TelemetryEvent": TelemetryEvent,
    "Anomaly": Anomaly,
    "Incident": Incident,
    "Evidence": Evidence,
    "Investigation": Investigation,
    "RCA": RCA,
    "Remediation": Remediation,
    "AuditEvent": AuditEvent,
    "Notification": Notification,
    "TopologyEvent": TopologyEvent,
    "ChangeEvent": ChangeEvent,
}
"""Model-name -> Pydantic model registry for the frozen v1 contract."""


# --------------------------------------------------------------------------
# Documented migrations (hypothetical v1 -> v2)
# --------------------------------------------------------------------------

MIGRATIONS: Dict[str, Dict[str, str]] = {
    "severity.enum.extend.emergency": {
        "from": "v1",
        "to": "v2",
        "scope": "Anomaly.severity, Incident.severity",
        "change": "extend Severity enum with 'emergency' ranked above 'critical'",
        "strategy": (
            "additive: v1 payloads parse under v2 unchanged (old producers "
            "omitting new fields still parse); v2 'emergency' downgrades to "
            "'critical' for v1 consumers; legacy alias 'crit' normalizes to "
            "'critical'"
        ),
    },
}
"""Human/machine-readable log of hypothetical contract changes. Each entry
documents scope, change, and the compat strategy. Executable counterparts
live in :func:`migrate_v1_to_v2` / :func:`downgrade_v2_to_v1`."""

_SEVERITY_ALIASES = {
    "crit": "critical",
    "warn": "warning",
    "err": "critical",
    "info": "info",
    "warning": "warning",
    "critical": "critical",
    "emergency": "emergency",  # v2 value: passes through on migrate
}


def migrate_v1_to_v2(d: dict) -> dict:
    """Migrate a v1 payload dict toward the hypothetical v2 contract.

    * Normalizes legacy severity aliases (e.g. ``"crit"`` -> ``"critical"``).
    * Passes v2 values (e.g. ``"emergency"``) through untouched.
    * Stamps ``schema_version = "v2"``.
    * Never mutates the input.
    """
    if not isinstance(d, dict):
        raise ValueError(f"migrate_v1_to_v2 expects a dict, got {type(d).__name__}")
    out = dict(d)
    sev = out.get("severity")
    if isinstance(sev, str):
        out["severity"] = _SEVERITY_ALIASES.get(sev.lower(), sev)
    out["schema_version"] = "v2"
    return out


def downgrade_v2_to_v1(d: dict) -> dict:
    """Downgrade a v2 payload dict back to the frozen v1 contract.

    The v2-only ``"emergency"`` severity maps to v1 ``"critical"`` so v1
    consumers never see an unknown enum value. Never mutates the input.
    """
    if not isinstance(d, dict):
        raise ValueError(f"downgrade_v2_to_v1 expects a dict, got {type(d).__name__}")
    out = dict(d)
    if out.get("severity") == "emergency":
        out["severity"] = "critical"
    out["schema_version"] = "v1"
    return out
