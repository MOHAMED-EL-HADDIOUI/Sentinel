"""Phase 2 contract-freeze tests: all 11 v1 models, envelope validation,
unknown-field rejection, v1->v2 migration, and consumer compatibility."""

import pathlib
import sys
import uuid

import pytest
from pydantic import ConfigDict, ValidationError

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from libs.contracts.v1 import (
    MIGRATIONS,
    V1_MODELS,
    Incident,
    downgrade_v2_to_v1,
    migrate_v1_to_v2,
)
from libs.contracts.validate import parse, schema_version_of, validate_envelope

TS = "2026-09-06T12:00:00Z"

# Minimal valid dict per model: envelope + required domain fields only.
# Optional (new) fields are deliberately omitted to prove old producers parse.
MINIMAL = {
    "TelemetryEvent": ({"service": "api-gateway"}, "telemetry"),
    "Anomaly": ({"service": "api-gateway"}, "anomaly"),
    "Incident": ({"title": "p99 latency breach"}, "incident"),
    "Evidence": ({"incident_id": "inc-1"}, "evidence"),
    "Investigation": ({"incident_id": "inc-1"}, "investigation"),
    "RCA": ({"incident_id": "inc-1", "root_cause": "bad deploy"}, "rca"),
    "Remediation": ({"incident_id": "inc-1", "action": "rollback"}, "remediation"),
    "AuditEvent": ({"actor": "sre-agent", "action": "incident.create"}, "audit"),
    "Notification": ({"message": "incident inc-1 opened"}, "notification"),
    "TopologyEvent": ({"node_id": "node-42"}, "topology"),
    "ChangeEvent": ({"service": "checkout", "change_id": "chg-7"}, "change"),
}


def env(event_type):
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "tenant_id": "tenant-a",
        "timestamp": TS,
    }


def minimal(model_name):
    domain, event_type = MINIMAL[model_name]
    return {"model": model_name, "dict": {**env(event_type), **domain}}


def test_registry_has_all_11_models():
    assert len(V1_MODELS) == 11
    assert set(V1_MODELS) == set(MINIMAL)


def test_all_models_parse_minimal_valid_dicts():
    for model_name in V1_MODELS:
        m = minimal(model_name)
        obj = parse(m["model"], m["dict"])
        assert type(obj) is V1_MODELS[model_name]
        # envelope defaults applied for fields old producers omit
        assert obj.schema_version == "v1"
        assert obj.correlation_id == ""
        assert obj.causation_id == ""
        assert obj.tenant_id == "tenant-a"
        assert obj.attributes == {}
        # round-trip: serialized form re-parses
        assert parse(model_name, obj.model_dump(mode="json")) == obj


def test_envelope_validation_rejects_missing_tenant_id_and_timestamp():
    base = {**env("incident"), "title": "x"}
    for field in ("tenant_id", "timestamp"):
        bad = {k: v for k, v in base.items() if k != field}
        with pytest.raises(ValueError, match=f".*{field}.*"):
            validate_envelope(bad)
        with pytest.raises(ValueError):
            parse("Incident", bad)
    # error lists EVERY missing field at once
    with pytest.raises(ValueError, match="tenant_id"):
        validate_envelope({"event_id": "x"})
    try:
        validate_envelope({"event_id": "x"})
    except ValueError as exc:
        assert "timestamp" in str(exc) and "event_type" in str(exc)


def test_unknown_field_rejected_for_all_models():
    for model_name in V1_MODELS:
        m = minimal(model_name)
        bad = {**m["dict"], "bogus_field": "nope"}
        with pytest.raises(ValidationError):
            parse(model_name, bad)


def test_schema_version_of():
    assert schema_version_of({"schema_version": "v1"}) == "v1"
    assert schema_version_of({}) == "v1"  # pre-versioning producers
    assert schema_version_of(migrate_v1_to_v2({"severity": "warning"})) == "v2"


def test_v1_to_v2_migration():
    assert "severity.enum.extend.emergency" in MIGRATIONS
    entry = MIGRATIONS["severity.enum.extend.emergency"]
    assert entry["from"] == "v1" and entry["to"] == "v2" and "emergency" in entry["change"]

    v1 = {**env("anomaly"), "service": "api-gateway", "severity": "critical"}
    v2 = migrate_v1_to_v2(v1)
    assert v2["schema_version"] == "v2"
    assert v2["severity"] == "critical"
    assert "schema_version" not in v1  # input not mutated

    # legacy alias normalized
    assert migrate_v1_to_v2({"severity": "crit"})["severity"] == "critical"
    # v2 value passes through; downgrade maps it back for v1 consumers
    assert migrate_v1_to_v2({"severity": "emergency"})["severity"] == "emergency"
    assert downgrade_v2_to_v1({"severity": "emergency", "schema_version": "v2"}) == {
        "severity": "critical",
        "schema_version": "v1",
    }


def test_consumer_compat_optional_field_added():
    # A v1 Incident serialized by an old producer (no 'status' key on the wire)
    # still parses once the consumer adds that optional field with a default.
    old_wire = {**env("incident"), "title": "disk pressure"}
    assert "status" not in old_wire
    assert parse("Incident", old_wire).status == "open"

    # Same-model-minus-field: drop an optional field from serialized output,
    # re-parse, default is restored.
    inc = parse("Incident", {**old_wire, "status": "acknowledged"})
    redacted = inc.model_dump(mode="json")
    del redacted["status"]
    assert parse("Incident", redacted).status == "open"

    # Simulate a consumer that adds a brand-new optional field: old payloads
    # (which lack it) must still parse, with the default applied.
    class IncidentPlus(Incident):
        model_config = ConfigDict(extra="forbid")
        priority: int = 3

    assert IncidentPlus.model_validate(inc.model_dump(mode="json")).priority == 3


def test_parse_unknown_model_rejected():
    with pytest.raises(ValueError, match="unknown model"):
        parse("Nope", env("nope"))
