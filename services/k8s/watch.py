"""Kubernetes state collector.

Reads cluster state via the Kubernetes REST API (pods, nodes, deployments,
events) using bearer-token auth. Pure Python; ``httpx`` is imported lazily so
this module imports cleanly with no live cluster and no extra dependencies.

Recorded-JSON helpers (:func:`summarize_pods`, :func:`to_k8s_events`) are pure
functions over decoded API JSON and are unit-tested with inline fixtures.
"""

from __future__ import annotations

import random
import time
from typing import Any


def summarize_pods(pods_json: dict[str, Any]) -> dict[str, int]:
    """Summarize pod health from a decoded ``GET /api/v1/pods`` List response.

    Returns ``{restarts, oomkilled, crashloop, pending, probe_failures}`` where:

    - ``restarts``: sum of ``restartCount`` over all (init+)container statuses.
    - ``oomkilled``: pods with >= 1 container whose current or last terminated
      state has ``reason == "OOMKilled"`` (counted once per pod).
    - ``crashloop``: pods with >= 1 container waiting with
      ``reason == "CrashLoopBackOff"`` (counted once per pod).
    - ``pending``: pods whose ``status.phase == "Pending"``.
    - ``probe_failures``: containers whose waiting/terminated message mentions
      ``probe``/``liveness``/``readiness`` (counted per container).
    """
    items = pods_json.get("items", []) if isinstance(pods_json, dict) else []
    restarts = 0
    oomkilled = 0
    crashloop = 0
    pending = 0
    probe_failures = 0

    for pod in items:
        if not isinstance(pod, dict):
            continue
        status = pod.get("status", {}) or {}
        if status.get("phase") == "Pending":
            pending += 1
        seen_oom = False
        seen_crash = False
        containers: list[Any] = []
        for key in ("containerStatuses", "initContainerStatuses"):
            states = status.get(key) or []
            if isinstance(states, list):
                containers.extend(s for s in states if isinstance(s, dict))
        for cs in containers:
            try:
                restarts += int(cs.get("restartCount", 0) or 0)
            except (TypeError, ValueError):
                pass
            state = cs.get("state", {}) or {}
            waiting = state.get("waiting", {}) or {}
            terminated = state.get("terminated", {}) or {}
            last_terminated = (cs.get("lastState", {}) or {}).get("terminated", {}) or {}
            reasons = {waiting.get("reason"), terminated.get("reason"), last_terminated.get("reason")}
            if "CrashLoopBackOff" in reasons and not seen_crash:
                crashloop += 1
                seen_crash = True
            if (
                terminated.get("reason") == "OOMKilled"
                or last_terminated.get("reason") == "OOMKilled"
            ) and not seen_oom:
                oomkilled += 1
                seen_oom = True
            msg = str(waiting.get("message") or "") + " " + str(
                terminated.get("message") or ""
            )
            low = msg.lower()
            if "probe" in low or "liveness" in low or "readiness" in low:
                probe_failures += 1

    return {
        "restarts": restarts,
        "oomkilled": oomkilled,
        "crashloop": crashloop,
        "pending": pending,
        "probe_failures": probe_failures,
    }


def to_k8s_events(
    events_json: dict[str, Any],
    tenant: str = "default",
    cluster: str = "local",
) -> list[dict[str, Any]]:
    """Convert a decoded ``GET /api/v1/events`` List response to Sentinel envelopes.

    Each envelope has ``event_id, tenant, cluster, kind, reason, message, ts``
    plus ``object``/``type``/``count`` context fields.
    """
    items = events_json.get("items", []) if isinstance(events_json, dict) else []
    out: list[dict[str, Any]] = []
    for e in items:
        if not isinstance(e, dict):
            continue
        meta = e.get("metadata", {}) or {}
        involved = e.get("involvedObject", {}) or {}
        name = meta.get("name", "")
        reason = e.get("reason", "") or ""
        event_id = meta.get("uid") or name or f"{involved.get('name', '')}-{reason}"
        ts = (
            e.get("lastTimestamp")
            or e.get("eventTime")
            or e.get("firstTimestamp")
            or meta.get("creationTimestamp", "")
            or ""
        )
        # Normalize nested eventTime objects (corev1 Event v1 shape).
        if isinstance(ts, dict):
            ts = ""
        out.append(
            {
                "event_id": event_id,
                "tenant": tenant,
                "cluster": cluster,
                "kind": involved.get("kind", "Unknown") or "Unknown",
                "reason": reason,
                "message": e.get("message", "") or "",
                "ts": ts,
                "object": f"{involved.get('namespace', '')}/{involved.get('name', '')}",
                "type": e.get("type", "") or "",
                "count": e.get("count", 1) or 1,
            }
        )
    return out


class K8sClient:
    """Minimal Kubernetes REST client (bearer token, 10s timeout, 3 tries + jitter)."""

    def __init__(self, api_server: str, token: str, namespace: str = "default") -> None:
        self.api_server = api_server.rstrip("/")
        self.token = token
        self.namespace = namespace

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}", "Accept": "application/json"}

    def _get(self, path: str) -> dict[str, Any]:
        """GET ``path`` with up-to-3 attempts and exponential backoff + jitter."""
        try:
            import httpx  # lazy: no live-cluster/network dependency at import time
        except ImportError as exc:  # graceful fallback when httpx is unavailable
            raise RuntimeError("httpx is required for live K8s API calls") from exc
        url = f"{self.api_server}{path}"
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                with httpx.Client(timeout=10.0) as client:
                    resp = client.get(url, headers=self._headers())
                resp.raise_for_status()
                data = resp.json()
                return data if isinstance(data, dict) else {"items": data}
            except Exception as exc:  # noqa: BLE001 - retry on any transport/HTTP error
                last_err = exc
                if attempt < 2:
                    time.sleep(random.uniform(0, 0.1 * (2**attempt)))
        assert last_err is not None
        raise last_err

    def list_pods(self) -> dict[str, Any]:
        return self._get(f"/api/v1/namespaces/{self.namespace}/pods")

    def list_nodes(self) -> dict[str, Any]:
        return self._get("/api/v1/nodes")

    def list_deployments(self) -> dict[str, Any]:
        return self._get(f"/apis/apps/v1/namespaces/{self.namespace}/deployments")

    def list_events(self) -> dict[str, Any]:
        return self._get(f"/api/v1/namespaces/{self.namespace}/events")

    def pod_summary(self) -> dict[str, int]:
        return summarize_pods(self.list_pods())

    def sentinel_events(
        self, tenant: str = "default", cluster: str = "local"
    ) -> list[dict[str, Any]]:
        return to_k8s_events(self.list_events(), tenant=tenant, cluster=cluster)
