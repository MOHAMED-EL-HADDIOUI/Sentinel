"""Sentinel service-level metrics: extends ``libs/observability/metrics.py``.

This module IMPORTS the shared pipeline collectors (ingest / dropped /
detection / RCA latency) and ADDS the API- and SLO-facing collectors used
by gateway wiring and burn-rate alerting. It defines no duplicate
collectors: ``sentinel_detection_latency`` and ``sentinel_rca_latency``
are aliases of the existing ``sentinel_detection_latency_seconds`` /
``sentinel_rca_latency_seconds`` histograms.

Reimport-safe: collectors are created via ``_get_or_create`` against the
default REGISTRY, so reloads, test doubles, and multi-import styles
(file-path loading or package import) never raise duplicate-registration
errors.
"""
from __future__ import annotations

import importlib.util
import pathlib
import sys
from types import SimpleNamespace

_SHARED_FILE = (
    pathlib.Path(__file__).resolve().parents[1] / "observability" / "metrics.py"
).resolve()


def _shared_metrics():
    """Return the shared observability module without double-executing it.

    The same file (libs/observability/metrics.py) is reachable under
    several module names across the repo: ``libs.observability.metrics``
    (package style) and ``observability.metrics`` (gateway inserts
    ``<root>/libs`` on sys.path and imports top-level). Executing it twice
    raises duplicate-registration errors in prometheus_client, so:
    1. reuse any sys.modules entry already loaded from that file;
    2. else import it canonically;
    3. else reuse the live collectors from the REGISTRY;
    4. else file-load it (fresh interpreter state).
    """
    for mod in list(sys.modules.values()):
        f = getattr(mod, "__file__", None)
        if not f:
            continue
        try:
            if pathlib.Path(f).resolve() == _SHARED_FILE:
                return mod
        except (OSError, ValueError, RuntimeError):
            continue
    try:
        from libs.observability import metrics as shared

        return shared
    except ImportError:
        pass
    det = _registry_lookup("sentinel_detection_latency_seconds")
    rca = _registry_lookup("sentinel_rca_latency_seconds")
    if det is not None and rca is not None:
        return SimpleNamespace(DETECTION_LAT=det, RCA_LAT=rca)
    _spec = importlib.util.spec_from_file_location(
        "sentinel_obs_shared_observability_metrics", str(_SHARED_FILE)
    )
    _shared = importlib.util.module_from_spec(_spec)
    sys.modules[_spec.name] = _shared
    _spec.loader.exec_module(_shared)
    return _shared


def _registry_lookup(name):
    from prometheus_client import REGISTRY as _REG

    return _REG._names_to_collectors.get(name)


_shared = _shared_metrics()
_SHARED_DETECTION_LAT = _shared.DETECTION_LAT
_SHARED_RCA_LAT = _shared.RCA_LAT

from prometheus_client import REGISTRY, Counter, Gauge, Histogram


def _get_or_create(cls, name: str, documentation: str, labelnames=()):
    existing = REGISTRY._names_to_collectors.get(name)
    if existing is not None:
        return existing
    if labelnames:
        return cls(name, documentation, list(labelnames))
    return cls(name, documentation)


API_LATENCY = _get_or_create(
    Histogram, "sentinel_api_latency", "API request latency seconds", ("route",))
ERROR_RATE = _get_or_create(
    Counter, "sentinel_error_rate", "API errors", ("route", "code"))
INCIDENT_LATENCY = _get_or_create(
    Histogram, "sentinel_incident_latency", "incident processing latency seconds")
AI_LATENCY = _get_or_create(
    Histogram, "sentinel_ai_latency", "AI pipeline latency seconds")
REMEDIATION_SUCCESS = _get_or_create(
    Counter, "sentinel_remediation_success", "remediation outcomes", ("result",))
FALSE_POSITIVE_RATE = _get_or_create(
    Gauge, "sentinel_false_positive_rate", "detection false positive rate")
INGEST_RATE = _get_or_create(
    Counter, "sentinel_ingest_rate", "ingested events")
EVENT_DROP_RATE = _get_or_create(
    Counter, "sentinel_event_drop_rate", "dropped events", ("reason",))

# Aliases of the shared pipeline collectors (NOT duplicates).
DETECTION_LATENCY = _SHARED_DETECTION_LAT
RCA_LATENCY = _SHARED_RCA_LAT

# Lowercase spec-name aliases so `metrics.sentinel_api_latency` etc. resolve
# to the live collectors.
sentinel_api_latency = API_LATENCY
sentinel_error_rate = ERROR_RATE
sentinel_detection_latency = DETECTION_LATENCY
sentinel_incident_latency = INCIDENT_LATENCY
sentinel_rca_latency = RCA_LATENCY
sentinel_ai_latency = AI_LATENCY
sentinel_remediation_success = REMEDIATION_SUCCESS
sentinel_false_positive_rate = FALSE_POSITIVE_RATE
sentinel_ingest_rate = INGEST_RATE
sentinel_event_drop_rate = EVENT_DROP_RATE

ALL_METRICS = {
    "sentinel_api_latency": API_LATENCY,
    "sentinel_error_rate": ERROR_RATE,
    "sentinel_detection_latency": DETECTION_LATENCY,
    "sentinel_incident_latency": INCIDENT_LATENCY,
    "sentinel_rca_latency": RCA_LATENCY,
    "sentinel_ai_latency": AI_LATENCY,
    "sentinel_remediation_success": REMEDIATION_SUCCESS,
    "sentinel_false_positive_rate": FALSE_POSITIVE_RATE,
    "sentinel_ingest_rate": INGEST_RATE,
    "sentinel_event_drop_rate": EVENT_DROP_RATE,
}

__all__ = [
    "API_LATENCY", "ERROR_RATE", "DETECTION_LATENCY", "INCIDENT_LATENCY",
    "RCA_LATENCY", "AI_LATENCY", "REMEDIATION_SUCCESS",
    "FALSE_POSITIVE_RATE", "INGEST_RATE", "EVENT_DROP_RATE",
    "sentinel_api_latency", "sentinel_error_rate",
    "sentinel_detection_latency", "sentinel_incident_latency",
    "sentinel_rca_latency", "sentinel_ai_latency",
    "sentinel_remediation_success", "sentinel_false_positive_rate",
    "sentinel_ingest_rate", "sentinel_event_drop_rate",
    "ALL_METRICS",
]
