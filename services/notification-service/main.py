"""Alert routing: slack/teams/email/pagerduty/opsgenie/webhook by team/service/severity/env/tenant."""
import copy
import hashlib
import hmac
import json
import time
import uuid
from typing import Any, Callable, Optional
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException

app = FastAPI(title="notification-service")

PAGERDUTY_EVENTS_URL = "https://events.pagerduty.com/v2/enqueue"
REQUEST_TIMEOUT = 10.0

_SEVERITY_COLORS = {
    "critical": "FF0000",
    "emergency": "FF0000",
    "high": "FF8C00",
    "warning": "FF8C00",
    "warn": "FF8C00",
    "info": "0076D7",
    "ok": "00CC66",
    "low": "00CC66",
}

_PD_SEVERITY_MAP = {
    "emergency": "critical",
    "critical": "critical",
    "high": "error",
    "error": "error",
    "warning": "warning",
    "warn": "warning",
    "info": "info",
    "low": "info",
    "ok": "info",
}


def _ensure_https(url: str, *, allow_localhost_http: bool = True) -> str:
    """Validate that a webhook URL uses https (localhost http allowed for tests)."""
    if not url or not isinstance(url, str):
        raise ValueError("webhook URL must be a non-empty string")
    parsed = urlparse(url)
    if parsed.scheme == "https" and parsed.hostname:
        return url
    if allow_localhost_http and parsed.scheme == "http" and parsed.hostname in (
        "127.0.0.1",
        "localhost",
        "::1",
    ):
        return url
    raise ValueError(f"URL must use https (got {url!r})")


def send_slack(webhook_url: str, text: str, blocks: Optional[list] = None) -> dict:
    """POST JSON {text, blocks} to a Slack incoming webhook. 10s timeout, raise on non-2xx."""
    _ensure_https(webhook_url)
    payload: dict[str, Any] = {"text": text}
    if blocks is not None:
        payload["blocks"] = blocks
    resp = httpx.post(webhook_url, json=payload, timeout=REQUEST_TIMEOUT)
    if not 200 <= resp.status_code < 300:
        raise RuntimeError(f"slack webhook failed: {resp.status_code} {resp.text[:500]}")
    return {"ok": True, "status_code": resp.status_code}


def send_teams(
    webhook_url: str,
    title: str,
    text: str,
    severity: str = "info",
) -> dict:
    """POST MessageCard JSON to a Teams incoming webhook."""
    _ensure_https(webhook_url)
    theme_color = _SEVERITY_COLORS.get(str(severity).lower(), "0076D7")
    payload = {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": theme_color,
        "title": title,
        "text": text,
    }
    resp = httpx.post(webhook_url, json=payload, timeout=REQUEST_TIMEOUT)
    if not 200 <= resp.status_code < 300:
        raise RuntimeError(f"teams webhook failed: {resp.status_code} {resp.text[:500]}")
    return {"ok": True, "status_code": resp.status_code}


def send_pagerduty(
    routing_key: str,
    summary: str,
    severity: str = "info",
    source: str = "sentinel",
    api_url: str = PAGERDUTY_EVENTS_URL,
) -> dict:
    """POST a trigger event to PagerDuty Events API v2."""
    if not routing_key or not isinstance(routing_key, str):
        raise ValueError("pagerduty routing_key must be a non-empty string")
    pd_sev = _PD_SEVERITY_MAP.get(str(severity).lower(), "info")
    valid = {"critical", "error", "warning", "info"}
    if pd_sev not in valid:
        pd_sev = "info"
    payload = {
        "routing_key": routing_key,
        "event_action": "trigger",
        "payload": {
            "summary": summary,
            "severity": pd_sev,
            "source": source,
        },
    }
    resp = httpx.post(api_url, json=payload, timeout=REQUEST_TIMEOUT)
    if not 200 <= resp.status_code < 300:
        raise RuntimeError(f"pagerduty event failed: {resp.status_code} {resp.text[:500]}")
    return {"ok": True, "status_code": resp.status_code}


def _webhook_signature(secret: str, body_bytes: bytes) -> str:
    return hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()


def send_webhook(url: str, payload: dict, secret: Optional[str] = None) -> dict:
    """POST JSON to a generic webhook; add X-Signature-256 HMAC-SHA256 hex header if secret given."""
    _ensure_https(url)
    if not isinstance(payload, dict):
        raise ValueError("webhook payload must be a dict")
    body_bytes = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if secret:
        headers["X-Signature-256"] = _webhook_signature(secret, body_bytes)
    resp = httpx.post(url, content=body_bytes, headers=headers, timeout=REQUEST_TIMEOUT)
    if not 200 <= resp.status_code < 300:
        raise RuntimeError(f"webhook failed: {resp.status_code} {resp.text[:500]}")
    return {"ok": True, "status_code": resp.status_code}


# ---------------------------------------------------------------------------
# Phase 26: notification reliability (ledger, dedup, retry, rate limit, health)
# ---------------------------------------------------------------------------

DELIVERIES: list[dict[str, Any]] = []
HEALTH: dict[str, dict[str, Any]] = {}
RATE_LIMITS: dict[str, float] = {
    "slack": 1.0,
    "teams": 1.0,
    "pagerduty": 5.0,
    "webhook": 10.0,
}
_BUCKETS: dict[str, dict[str, float]] = {}
_IDEMPOTENCY: dict[str, dict[str, Any]] = {}

DEDUP_WINDOW_S = 300.0
MAX_ATTEMPTS = 3
RETRY_DELAYS = [0.0, 2.0, 8.0]


def _default_sleep(seconds: float) -> None:
    time.sleep(seconds)


SLEEP_FN: Callable[[float], None] = _default_sleep
NOW_FN: Optional[Callable[[], float]] = None


def _now() -> float:
    if NOW_FN is not None:
        return NOW_FN()
    return time.time()


def reset_reliability_state() -> None:
    """Clear ledger, health, rate-limit buckets and idempotency cache (used by tests)."""
    DELIVERIES.clear()
    HEALTH.clear()
    _BUCKETS.clear()
    _IDEMPOTENCY.clear()


def _dedup_key(channel: str, severity: str, team: str, service: str, text: str) -> str:
    raw = "".join([str(channel), str(severity), str(team), str(service), str(text)])
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _find_recent_duplicate(dedup_key: str) -> Optional[dict[str, Any]]:
    now = _now()
    for rec in reversed(DELIVERIES):
        if rec.get("dedup_key") == dedup_key and (now - float(rec.get("ts", 0))) <= DEDUP_WINDOW_S:
            return rec
    return None


def _health_entry(channel: str) -> dict[str, Any]:
    entry = HEALTH.get(channel)
    if entry is None:
        entry = {"ok": 0, "fail": 0, "last_ok": None, "last_fail": None, "consecutive_fail": 0}
        HEALTH[channel] = entry
    return entry


def _health_ok(channel: str) -> None:
    entry = _health_entry(channel)
    entry["ok"] += 1
    entry["last_ok"] = _now()
    entry["consecutive_fail"] = 0


def _health_fail(channel: str) -> None:
    entry = _health_entry(channel)
    entry["fail"] += 1
    entry["last_fail"] = _now()
    entry["consecutive_fail"] += 1


def _check_rate_limit(channel: str) -> bool:
    """Per-channel token bucket. Returns True (and consumes a token) if a send may proceed."""
    try:
        rate = float(RATE_LIMITS.get(channel, 10.0))
    except (TypeError, ValueError):
        rate = 10.0
    if rate <= 0:
        return False
    now = _now()
    bucket = _BUCKETS.get(channel)
    if bucket is None:
        bucket = {"tokens": rate, "last": now}
        _BUCKETS[channel] = bucket
    else:
        elapsed = now - bucket["last"]
        if elapsed > 0:
            bucket["tokens"] = min(rate, bucket["tokens"] + elapsed * rate)
        bucket["last"] = now
    if bucket["tokens"] >= 1.0:
        bucket["tokens"] -= 1.0
        return True
    return False


def _send_with_retry(channel: str, send_fn: Callable[[], Any]) -> tuple[str, int, Optional[str]]:
    """Send with exponential backoff (immediate, +2s, +8s). Returns (status, attempts, last_error)."""
    attempts = 0
    last_error: Optional[str] = None
    send_attempted = False
    for i in range(MAX_ATTEMPTS):
        if i > 0:
            delay = RETRY_DELAYS[i] if i < len(RETRY_DELAYS) else RETRY_DELAYS[-1]
            SLEEP_FN(delay)
        attempts += 1
        if not _check_rate_limit(channel):
            last_error = "rate_limited"
            _health_fail(channel)
            continue
        send_attempted = True
        try:
            send_fn()
        except ValueError as exc:  # non-retryable (e.g. bad URL): fail fast
            last_error = f"{type(exc).__name__}: {exc}"[:500]
            _health_fail(channel)
            return ("FAILED", attempts, last_error)
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"[:500]
            _health_fail(channel)
            continue
        _health_ok(channel)
        return ("SENT", attempts, None)
    if not send_attempted:
        return ("RETRYING", attempts, last_error or "rate_limited")
    return ("DLQ", attempts, last_error)


def _deliver_channel(
    channel: str,
    severity: str,
    team: str,
    service: str,
    text: str,
    send_fn: Callable[[], Any],
) -> tuple[dict[str, Any], bool]:
    """Deliver one channel with dedup + retry. Returns (record, deduped)."""
    key = _dedup_key(channel, severity, team, service, text)
    dup = _find_recent_duplicate(key)
    if dup is not None:
        return dup, True
    status, attempts, last_error = _send_with_retry(channel, send_fn)
    record: dict[str, Any] = {
        "id": uuid.uuid4().hex[:12],
        "ts": _now(),
        "channel": channel,
        "severity": str(severity),
        "team": team,
        "status": status,
        "attempts": attempts,
        "last_error": last_error,
        "dedup_key": key,
    }
    DELIVERIES.append(record)
    return record, False


def _result_for_record(record: dict[str, Any], deduped: bool) -> dict[str, Any]:
    base: dict[str, Any] = {"delivery_id": record["id"]}
    if deduped:
        base["deduped"] = True
    status = record.get("status")
    if status == "SENT":
        return {"status": "ok", **base}
    if status == "RETRYING":
        return {
            "status": "retrying",
            "detail": record.get("last_error") or "rate_limited",
            "reason": "rate_limited",
            **base,
        }
    return {"status": "error", "detail": record.get("last_error") or status, **base}


def _deliver(body: dict) -> dict:
    sev = str(body.get("severity", "info"))
    team = body.get("team", "sre")
    service = body.get("service", "sentinel")
    text = body.get("text", f"{service} [{sev}]")
    channels = body.get("channels") or {}

    slack_url = channels.get("slack_url")
    teams_url = channels.get("teams_url")
    pagerduty_key = channels.get("pagerduty_key")
    webhook_url = channels.get("webhook_url")
    webhook_secret = channels.get("webhook_secret")

    results: dict[str, dict[str, Any]] = {}

    if slack_url:
        try:
            rec, deduped = _deliver_channel("slack", sev, team, service, text, lambda: send_slack(slack_url, text))
            results["slack"] = _result_for_record(rec, deduped)
        except Exception as exc:  # never bubble to a 500
            results["slack"] = {"status": "error", "detail": f"{type(exc).__name__}: {exc}"[:500]}
    else:
        results["slack"] = {"status": "skipped"}

    if teams_url:
        try:
            title = f"{service} [{sev}]"
            rec, deduped = _deliver_channel(
                "teams", sev, team, service, text, lambda: send_teams(teams_url, title, text, severity=sev)
            )
            results["teams"] = _result_for_record(rec, deduped)
        except Exception as exc:
            results["teams"] = {"status": "error", "detail": f"{type(exc).__name__}: {exc}"[:500]}
    else:
        results["teams"] = {"status": "skipped"}

    if pagerduty_key:
        try:
            api_override = channels.get("pagerduty_api_url", PAGERDUTY_EVENTS_URL)
            rec, deduped = _deliver_channel(
                "pagerduty",
                sev,
                team,
                service,
                text,
                lambda: send_pagerduty(pagerduty_key, text, sev, service, api_url=api_override),
            )
            results["pagerduty"] = _result_for_record(rec, deduped)
        except Exception as exc:
            results["pagerduty"] = {"status": "error", "detail": f"{type(exc).__name__}: {exc}"[:500]}
    else:
        results["pagerduty"] = {"status": "skipped"}

    if webhook_url:
        try:
            rec, deduped = _deliver_channel(
                "webhook",
                sev,
                team,
                service,
                text,
                lambda: send_webhook(
                    webhook_url,
                    {"severity": sev, "team": team, "service": service, "text": text},
                    secret=webhook_secret,
                ),
            )
            results["webhook"] = _result_for_record(rec, deduped)
        except Exception as exc:
            results["webhook"] = {"status": "error", "detail": f"{type(exc).__name__}: {exc}"[:500]}
    else:
        results["webhook"] = {"status": "skipped"}

    return results


@app.post("/v1/notify")
async def notify(body: dict):
    sev = body.get("severity", "info")
    route = {"critical": "pagerduty+slack", "emergency": "pagerduty+slack+webhook"}.get(sev, "slack")
    idem_key = body.get("idempotency_key")
    if idem_key and idem_key in _IDEMPOTENCY:
        prev = copy.deepcopy(_IDEMPOTENCY[idem_key])
        prev["idempotent"] = True
        return prev
    delivery = _deliver(body)
    resp = {
        "routed": route,
        "severity": sev,
        "team": body.get("team", "sre"),
        "channels": delivery,
        "delivery": delivery,
        "delivery_ids": {ch: res.get("delivery_id") for ch, res in delivery.items() if res.get("delivery_id")},
    }
    if idem_key:
        _IDEMPOTENCY[idem_key] = copy.deepcopy(resp)
    return resp


@app.get("/v1/deliveries")
async def list_deliveries(status: Optional[str] = None):
    items = [d for d in DELIVERIES if status is None or d.get("status") == status]
    return {"deliveries": items, "count": len(items)}


@app.get("/v1/deliveries/{delivery_id}")
async def get_delivery(delivery_id: str):
    for rec in DELIVERIES:
        if rec.get("id") == delivery_id:
            return rec
    raise HTTPException(status_code=404, detail="delivery not found")


@app.get("/v1/channels")
async def channel_health():
    return HEALTH


@app.get("/healthz")
async def hz(): return {"ok": True}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8088)
