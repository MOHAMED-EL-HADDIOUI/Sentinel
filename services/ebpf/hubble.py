"""Hubble (Cilium) flow ingestor.

Pure functions over decoded Hubble flow JSON — no live cluster needed.
Accepts both bare flow dicts and hubble-relay envelopes (``{"flow": {...}}``).
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any


def _endpoint_name(ep: Any) -> str:
    if not isinstance(ep, dict):
        return "unknown"
    svc = ep.get("service") or ep.get("service_name")
    pod = ep.get("pod") or ep.get("pod_name") or ep.get("name")
    ns = ep.get("namespace") or ""
    base = str(svc or pod or "unknown")
    return f"{ns}/{base}" if ns else base


def _unwrap(flow: dict[str, Any]) -> dict[str, Any]:
    inner = flow.get("flow")
    if isinstance(inner, dict):
        return inner
    return flow


def _flow_bytes(f: dict[str, Any]) -> int:
    total = (f.get("bytes_sent", 0) or 0) + (f.get("bytes_received", 0) or 0)
    if total:
        return int(total)
    for key in ("bytes", "byte_count"):
        if f.get(key):
            try:
                return int(f[key])
            except (TypeError, ValueError):
                pass
    ip = f.get("IP") or f.get("ip") or {}
    if isinstance(ip, dict) and ip.get("byte_count"):
        try:
            return int(ip["byte_count"])
        except (TypeError, ValueError):
            pass
    return 0


def _latency_ms(f: dict[str, Any]) -> float | None:
    for key in ("latency_ns", "latencyNs"):
        if f.get(key) is not None:
            try:
                return float(f[key]) / 1e6
            except (TypeError, ValueError):
                pass
    raw = f.get("latency")
    if isinstance(raw, (int, float)):
        return float(raw) / 1e6  # Hubble reports latency in nanoseconds
    l7 = f.get("l7") or {}
    if isinstance(l7, dict):
        for key in ("latency_ns", "latencyNs"):
            if l7.get(key) is not None:
                try:
                    return float(l7[key]) / 1e6
                except (TypeError, ValueError):
                    pass
    return None


def _normalize_verdict(raw: Any) -> str:
    v = str(raw or "").upper()
    if "DROP" in v:
        return "dropped"
    if "FORWARD" in v:
        return "forwarded"
    if "AUDIT" in v:
        return "audit"
    if "REDIRECT" in v:
        return "redirected"
    return str(raw or "unknown").lower() or "unknown"


def _dst_port(f: dict[str, Any]) -> int | None:
    l4 = f.get("l4") or {}
    if isinstance(l4, dict):
        for proto in ("TCP", "UDP", "tcp", "udp"):
            info = l4.get(proto)
            if isinstance(info, dict):
                for key in ("destination_port", "dport", "dst_port"):
                    if info.get(key) is not None:
                        try:
                            return int(info[key])
                        except (TypeError, ValueError):
                            pass
    return None


def parse_flow(flow: dict[str, Any]) -> dict[str, Any]:
    """Parse one Hubble flow into ``{src, dst, bytes, latency_ms, verdict, is_dns, http_status}``."""
    f = _unwrap(flow)
    l7 = f.get("l7") or {}
    if not isinstance(l7, dict):
        l7 = {}
    http = l7.get("http") or {}
    if not isinstance(http, dict):
        http = {}
    status: int | None = None
    for key in ("status", "code"):
        if http.get(key) not in (None, ""):
            try:
                status = int(http[key])
                break
            except (TypeError, ValueError):
                pass
    dns = l7.get("dns")
    is_dns = isinstance(dns, dict) or _dst_port(f) == 53
    return {
        "src": _endpoint_name(f.get("source") or f.get("src")),
        "dst": _endpoint_name(f.get("destination") or f.get("dst")),
        "bytes": _flow_bytes(f),
        "latency_ms": _latency_ms(f),
        "verdict": _normalize_verdict(f.get("verdict")),
        "is_dns": bool(is_dns),
        "http_status": status,
    }


def _is_error(parsed: dict[str, Any]) -> bool:
    if parsed["verdict"] == "dropped":
        return True
    status = parsed.get("http_status")
    return isinstance(status, int) and status >= 500


def flows_to_edges(flows: list[dict[str, Any]]) -> list[dict[str, str | float | int]]:
    """Aggregate parsed/raw flows into service->service edges ``{src, dst, rps, err}``.

    ``rps`` is the flow count for the pair (a 1-second-window rate proxy);
    ``err`` is the count of errored flows (dropped verdict or HTTP >= 500).
    """
    counts: dict[tuple[str, str], int] = defaultdict(int)
    errs: dict[tuple[str, str], int] = defaultdict(int)
    for flow in flows:
        p = parse_flow(flow) if "src" not in flow else flow
        key = (str(p.get("src", "unknown")), str(p.get("dst", "unknown")))
        counts[key] += 1
        if _is_error(p):  # type: ignore[arg-type]
            errs[key] += 1
    edges = [
        {"src": src, "dst": dst, "rps": float(n), "err": errs[(src, dst)]}
        for (src, dst), n in counts.items()
    ]
    edges.sort(key=lambda e: (-float(e["rps"]), str(e["src"]), str(e["dst"])))
    return edges


def flows_to_evidence(flows: list[dict[str, Any]], service: str) -> list[dict[str, Any]]:
    """Build network evidence dicts for ``service`` from raw flows.

    Emits one ``{type: "network", finding, ...}`` dict per errored flow that
    touches ``service`` (as src or dst substring), plus a summary dict when two
    or more errors are seen.
    """
    evidence: list[dict[str, Any]] = []
    bad = 0
    for flow in flows:
        p = parse_flow(flow)
        if service not in p["src"] and service not in p["dst"]:
            continue
        if not _is_error(p):
            continue
        bad += 1
        if p["verdict"] == "dropped":
            finding = f"flow dropped: {p['src']} -> {p['dst']}"
        elif p.get("http_status"):
            finding = f"HTTP {p['http_status']}: {p['src']} -> {p['dst']}"
        elif p["is_dns"]:
            finding = f"DNS failure: {p['src']} -> {p['dst']}"
        else:
            finding = f"network error: {p['src']} -> {p['dst']}"
        evidence.append(
            {
                "type": "network",
                "service": service,
                "finding": finding,
                "src": p["src"],
                "dst": p["dst"],
                "verdict": p["verdict"],
                "http_status": p["http_status"],
                "bytes": p["bytes"],
                "latency_ms": p["latency_ms"],
            }
        )
    if bad >= 2:
        evidence.append(
            {
                "type": "network",
                "service": service,
                "finding": f"{bad} errored flows involving {service}",
                "count": bad,
            }
        )
    return evidence
