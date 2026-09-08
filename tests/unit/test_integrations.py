"""Integration-module tests: k8s watcher, hubble ingestor, cloud plugins.

All fixtures are recorded JSON inline — no live clusters, no network.
"""
import importlib.util
import os
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]


def load(rel: str, name: str):
    p = ROOT / rel
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


watch = load("services/k8s/watch.py", "itg_watch")
hubble = load("services/ebpf/hubble.py", "itg_hubble")
plugins = load("services/cloud/plugins.py", "itg_plugins")


# ------------------------------------------------------------ fixtures ---

PODS = {
    "items": [
        {  # OOMKilled via lastState
            "metadata": {"name": "api-7d9c", "namespace": "default"},
            "status": {
                "phase": "Running",
                "containerStatuses": [
                    {
                        "name": "api",
                        "restartCount": 5,
                        "state": {"running": {"startedAt": "2026-09-01T00:00:00Z"}},
                        "lastState": {"terminated": {"reason": "OOMKilled", "exitCode": 137}},
                    }
                ],
            },
        },
        {  # CrashLoopBackOff + probe message
            "metadata": {"name": "worker-abc", "namespace": "default"},
            "status": {
                "phase": "Running",
                "containerStatuses": [
                    {
                        "name": "worker",
                        "restartCount": 12,
                        "state": {
                            "waiting": {
                                "reason": "CrashLoopBackOff",
                                "message": "Liveness probe failed: HTTP 500",
                            }
                        },
                        "lastState": {"terminated": {"reason": "Error", "exitCode": 1}},
                    }
                ],
            },
        },
        {  # Pending, never started
            "metadata": {"name": "batch-xyz", "namespace": "default"},
            "status": {"phase": "Pending", "containerStatuses": []},
        },
        {  # healthy
            "metadata": {"name": "web-123", "namespace": "default"},
            "status": {
                "phase": "Running",
                "containerStatuses": [
                    {
                        "name": "web",
                        "restartCount": 0,
                        "state": {"running": {"startedAt": "2026-09-01T00:00:00Z"}},
                        "lastState": {},
                    }
                ],
            },
        },
    ]
}

EVENTS = {
    "items": [
        {
            "metadata": {"name": "api-oom.1", "uid": "uid-1", "creationTimestamp": "2026-09-01T00:01:00Z"},
            "involvedObject": {"kind": "Pod", "namespace": "default", "name": "api-7d9c"},
            "reason": "OOMKilled",
            "message": "Container api exceeded memory limit",
            "type": "Warning",
            "count": 3,
            "lastTimestamp": "2026-09-01T00:02:00Z",
        }
    ]
}

FLOWS = [
    {  # ok http flow, 2ms latency
        "source": {"namespace": "shop", "pod": "web-123"},
        "destination": {"namespace": "shop", "service": "api"},
        "l4": {"TCP": {"source_port": 51234, "destination_port": 8080}},
        "l7": {"type": "REQUEST", "http": {"status": "200"}, "latency_ns": 2_000_000},
        "verdict": "FORWARDED",
        "bytes_sent": 500,
        "bytes_received": 1500,
    },
    {  # 500 from api
        "flow": {
            "source": {"namespace": "shop", "pod": "web-123"},
            "destination": {"namespace": "shop", "service": "api"},
            "l4": {"TCP": {"source_port": 51235, "destination_port": 8080}},
            "l7": {"http": {"status": 500}},
            "verdict": "FORWARDED",
        },
    },
    {  # dropped UDP + DNS to core-dns
        "source": {"namespace": "shop", "service": "api"},
        "destination": {"namespace": "kube-system", "pod": "coredns-xyz"},
        "l4": {"UDP": {"source_port": 40000, "destination_port": 53}},
        "l7": {"dns": {"query": "db.internal."}},
        "verdict": "DROPPED",
    },
]


# --------------------------------------------------------------- tests ---

def test_pod_summary_counts():
    s = watch.summarize_pods(PODS)
    assert s["restarts"] == 17
    assert s["oomkilled"] == 1
    assert s["crashloop"] == 1
    assert s["pending"] == 1
    assert s["probe_failures"] == 1


def test_event_conversion_envelope():
    envs = watch.to_k8s_events(EVENTS, tenant="acme", cluster="prod-eu")
    assert len(envs) == 1
    e = envs[0]
    for key in ("event_id", "tenant", "cluster", "kind", "reason", "message", "ts"):
        assert key in e
    assert (e["event_id"], e["tenant"], e["cluster"]) == ("uid-1", "acme", "prod-eu")
    assert e["kind"] == "Pod" and e["reason"] == "OOMKilled"
    assert e["ts"] == "2026-09-01T00:02:00Z"


def test_hubble_parse():
    p = hubble.parse_flow(FLOWS[0])
    assert (p["src"], p["dst"]) == ("shop/web-123", "shop/api")
    assert p["bytes"] == 2000
    assert p["latency_ms"] == 2.0
    assert p["verdict"] == "forwarded"
    assert p["is_dns"] is False
    assert p["http_status"] == 200

    d = hubble.parse_flow(FLOWS[2])
    assert d["verdict"] == "dropped" and d["is_dns"] is True
    assert d["http_status"] is None


def test_hubble_edges():
    edges = hubble.flows_to_edges(FLOWS)
    by_pair = {(e["src"], e["dst"]): e for e in edges}
    web_api = by_pair[("shop/web-123", "shop/api")]
    assert web_api["rps"] == 2 and web_api["err"] == 1  # the HTTP 500
    dns = by_pair[("shop/api", "kube-system/coredns-xyz")]
    assert dns["rps"] == 1 and dns["err"] == 1  # dropped


def test_hubble_evidence():
    ev = hubble.flows_to_evidence(FLOWS, "shop/api")
    assert ev and all(e["type"] == "network" for e in ev)
    assert any("500" in e["finding"] for e in ev)
    assert any(e.get("count", 0) >= 2 for e in ev)  # summary entry
    assert hubble.flows_to_evidence(FLOWS, "nope") == []


def test_sigv4_header_format(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY")
    p = plugins.AwsProvider(region="us-east-1")
    import datetime

    ts = datetime.datetime(2026, 9, 5, 12, 0, 0, tzinfo=datetime.timezone.utc)
    h = p.signed_headers(
        "POST", "https://ec2.us-east-1.amazonaws.com/",
        body="Action=DescribeInstances&Version=2016-11-15",
        service="ec2", timestamp=ts,
    )
    auth = h["Authorization"]
    assert auth.startswith("AWS4-HMAC-SHA256 ")
    assert "SignedHeaders=" in auth and "Signature=" in auth
    sig = auth.rsplit("Signature=", 1)[1].strip()
    assert re.fullmatch(r"[0-9a-f]{64}", sig), sig
    assert "Credential=AKIDEXAMPLE/20260905/us-east-1/ec2/aws4_request" in auth


def test_provider_registry_errors():
    try:
        plugins.get_provider("digitalocean")
    except plugins.UnknownProvider:
        pass
    else:
        raise AssertionError("expected UnknownProvider")
    assert isinstance(plugins.get_provider("aws"), plugins.AwsProvider)
    assert isinstance(plugins.get_provider("GCP"), plugins.GcpProvider)


def test_azure_gcp_auth_error(monkeypatch):
    monkeypatch.delenv("AZURE_TOKEN", raising=False)
    monkeypatch.delenv("GCP_TOKEN", raising=False)
    try:
        plugins.AzureProvider(token=None).list_compute()
    except plugins.AuthError:
        pass
    else:
        raise AssertionError("expected Azure AuthError")
    try:
        plugins.GcpProvider(token=None).list_compute()
    except plugins.AuthError:
        pass
    else:
        raise AssertionError("expected GCP AuthError")
    # explicit tokens are accepted structurally (no network: patch httpx out)
    import httpx

    def boom(*a, **k):
        raise RuntimeError("no-network")

    monkeypatch.setattr(httpx, "Client", boom)
    try:
        plugins.AzureProvider(subscription_id="s", token="t").list_compute()
    except RuntimeError:
        pass
