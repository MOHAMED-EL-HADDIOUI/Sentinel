"""Envelope validation, model parsing, and version helpers (Phase 2).

Thin layer over :mod:`libs.contracts.v1`; stdlib + pydantic only.
"""

from __future__ import annotations

from typing import Any, Dict

from .v1 import V1_MODELS

REQUIRED_ENVELOPE_FIELDS = ("event_id", "event_type", "tenant_id", "timestamp")
"""Envelope fields a raw producer dict MUST carry.

``schema_version``, ``correlation_id`` and ``causation_id`` are optional on
the wire because the frozen models supply defaults (``"v1"``, ``""``, ``""``)
— old producers omitting them still parse.
"""


def validate_envelope(d: Dict[str, Any]) -> Dict[str, Any]:
    """Validate that ``d`` carries the required envelope fields.

    Returns ``d`` unchanged on success; raises ``ValueError`` listing every
    missing field otherwise.
    """
    if not isinstance(d, dict):
        raise ValueError(f"envelope must be a dict, got {type(d).__name__}")
    missing = [f for f in REQUIRED_ENVELOPE_FIELDS if f not in d]
    if missing:
        raise ValueError(f"missing envelope fields: {', '.join(missing)}")
    return d


def schema_version_of(d: Dict[str, Any]) -> str:
    """Return the payload's schema version (``"v1"`` when unstamped).

    Old producers that predate versioning carry no ``schema_version`` key and
    are treated as v1.
    """
    if not isinstance(d, dict):
        raise ValueError(f"schema_version_of expects a dict, got {type(d).__name__}")
    version = d.get("schema_version", "v1")
    return str(version)


def parse(model_name: str, d: Dict[str, Any]):
    """Validate the envelope, then parse ``d`` into the named v1 model.

    Raises ``ValueError`` for unknown model names or missing envelope fields;
    raises pydantic ``ValidationError`` (a ``ValueError``) for unknown fields
    or bad values — unknown fields are rejected via ``extra="forbid"``.
    """
    validate_envelope(d)
    try:
        model = V1_MODELS[model_name]
    except KeyError as exc:
        raise ValueError(
            f"unknown model: {model_name!r}; known models: {sorted(V1_MODELS)}"
        ) from exc
    return model.model_validate(d)
